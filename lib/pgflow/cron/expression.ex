defmodule PgFlow.Cron.Expression do
  @moduledoc """
  Cron expression parsing and timezone-aware next-run calculation.

  Centralizes `:crontab` parsing and next-run logic for the flow DSL,
  `PgFlow.Definitions`, `PgFlow.Cron.Scheduler`, and the dashboard. Always returns
  a UTC `DateTime` strictly after the reference timestamp `now`.

  `:crontab` differs from pg_cron in ways that would run the same expression on
  different days. This module evaluates expressions the way pg_cron does:

    * When day-of-month and weekday are both restricted, either one matches.
    * `*/n` counts from the first value of the field, so `*/3` months are
      January, April, July and October.

  ## Daylight saving time

  Schedules whose minute or hour starts with `*` follow elapsed time, so they keep
  running through a repeated hour. Schedules with a fixed time run once per day: a
  skipped time runs right after the gap, and a repeated time runs on its first pass.
  """

  alias Crontab.CronExpression
  alias Crontab.CronExpression.Parser, as: CronParser
  alias Crontab.Scheduler, as: CronScheduler

  @type next_run_error ::
          :invalid_expression
          | :reboot_unsupported
          | :invalid_timezone
          | :utc_only_time_zone_database
          | :no_next_run

  @doc """
  Normalizes PostgreSQL timezone aliases to IANA names understood by Elixir.

  Maps `"GMT"` and `"UTC"` to `"Etc/UTC"` and returns all other binaries unchanged.

  ## Examples

      iex> PgFlow.Cron.Expression.normalize_time_zone("UTC")
      "Etc/UTC"

      iex> PgFlow.Cron.Expression.normalize_time_zone("GMT")
      "Etc/UTC"

      iex> PgFlow.Cron.Expression.normalize_time_zone("America/New_York")
      "America/New_York"
  """
  @spec normalize_time_zone(String.t()) :: String.t()
  def normalize_time_zone(time_zone) when time_zone in ["GMT", "UTC"], do: "Etc/UTC"
  def normalize_time_zone(time_zone) when is_binary(time_zone), do: time_zone

  @doc """
  Computes the next UTC run time strictly after `now` for `expression` in `time_zone`.

  Evaluates the cron expression in wall-clock time for `time_zone` using the
  configured `Calendar.get_time_zone_database/0` and converts the result back to
  `"Etc/UTC"`. See the module documentation for daylight saving behavior.

  ## Returns

    * `{:ok, next_run_at}` - Next occurrence in `"Etc/UTC"`, guaranteed strictly after `now`
    * `{:error, :invalid_expression}` - `expression` is `nil` or cannot be parsed
    * `{:error, :reboot_unsupported}` - `expression` is `"@reboot"`
    * `{:error, :invalid_timezone}` - `time_zone` is invalid or cannot be resolved
    * `{:error, :utc_only_time_zone_database}` - `time_zone` is not UTC and the host
      application has no `:time_zone_database` configured
    * `{:error, :no_next_run}` - Valid expression with no future matching instant

  ## Examples

      iex> PgFlow.Cron.Expression.next_run_at("0 * * * *", "Etc/UTC", ~U[2026-12-15 12:00:00Z])
      {:ok, ~U[2026-12-15 13:00:00Z]}

      iex> PgFlow.Cron.Expression.next_run_at("@reboot", "Etc/UTC", ~U[2026-12-15 12:00:00Z])
      {:error, :reboot_unsupported}
  """
  @spec next_run_at(String.t() | nil, String.t() | nil, DateTime.t()) ::
          {:ok, DateTime.t()} | {:error, next_run_error()}
  def next_run_at(expression, time_zone, now \\ DateTime.utc_now())

  def next_run_at(expression, _time_zone, _now) when not is_binary(expression) do
    {:error, :invalid_expression}
  end

  def next_run_at(_expression, time_zone, _now)
      when not is_binary(time_zone) or time_zone == "" do
    {:error, :invalid_timezone}
  end

  def next_run_at(expression, time_zone, %DateTime{} = now) do
    normalized_tz = normalize_time_zone(time_zone)
    tz_db = Calendar.get_time_zone_database()

    with {:ok, cron_expr} <- parse(expression),
         :ok <- reject_reboot(cron_expr),
         {:ok, local_now} <- shift_zone(now, normalized_tz, tz_db) do
      cron_expr
      |> day_alternatives()
      |> Enum.map(&next_run(&1, local_now, tz_db, now))
      |> earliest()
    end
  end

  @doc """
  Computes the next UTC run time strictly after `now`, returning `nil` on error.

  Drop-in helper for operational summaries where unsupported expressions or
  unresolvable timezones should degrade to `nil`.

  ## Examples

      iex> PgFlow.Cron.Expression.next_run_at_or_nil("0 * * * *", "Etc/UTC", ~U[2026-12-15 12:00:00Z])
      ~U[2026-12-15 13:00:00Z]

      iex> PgFlow.Cron.Expression.next_run_at_or_nil("@reboot", "Etc/UTC", ~U[2026-12-15 12:00:00Z])
      nil
  """
  @spec next_run_at_or_nil(String.t() | nil, String.t() | nil, DateTime.t()) ::
          DateTime.t() | nil
  def next_run_at_or_nil(expression, time_zone, now \\ DateTime.utc_now()) do
    case next_run_at(expression, time_zone, now) do
      {:ok, next_run} -> next_run
      {:error, _reason} -> nil
    end
  end

  @doc """
  Parses `expression`, returning an error for anything that cannot be evaluated.

  Accepts five fields of numbers, names, ranges, lists and steps, an optional year,
  and `@` macros. Rejects the `L`, `W` and `#` extensions, which pg_cron does not
  support.

  ## Examples

      iex> {:ok, %Crontab.CronExpression{minute: [0]}} = PgFlow.Cron.Expression.parse("0 * * * *")

      iex> PgFlow.Cron.Expression.parse("0 0 L * *")
      {:error, :invalid_expression}
  """
  @spec parse(term()) :: {:ok, CronExpression.t()} | {:error, :invalid_expression}
  def parse(expression) when is_binary(expression) do
    fields = String.split(expression)

    with true <- supported_syntax?(fields),
         {:ok, %CronExpression{} = cron_expr} <- fields |> Enum.join(" ") |> CronParser.parse() do
      {:ok, cron_expr}
    else
      _ -> {:error, :invalid_expression}
    end
  end

  def parse(_expression), do: {:error, :invalid_expression}

  # `:crontab` raises or loops forever on some of its own extensions, such as `L/2`
  # and `0L`. Only let through numbers, three-letter names, ranges, lists and steps.
  defp supported_syntax?(["@" <> _]), do: true

  defp supported_syntax?(fields) when length(fields) in [5, 6] do
    Enum.all?(fields, fn field ->
      field
      |> String.split(",")
      |> Enum.all?(&(&1 =~ ~r/\A(\*|(\d+|[a-z]{3})(-(\d+|[a-z]{3}))?)(\/\d+)?\z/i))
    end)
  end

  defp supported_syntax?(_fields), do: false

  defp reject_reboot(%CronExpression{reboot: true}), do: {:error, :reboot_unsupported}
  defp reject_reboot(%CronExpression{}), do: :ok

  # `:crontab` requires both day fields to match. pg_cron accepts either one unless
  # a field starts with `*`, which is the earlier result of two expressions.
  defp day_alternatives(%CronExpression{day: day, weekday: weekday} = cron_expr) do
    cron_expr = %{
      cron_expr
      | day: Enum.map(day, &step_from(&1, 1, 31)),
        month: Enum.map(cron_expr.month, &step_from(&1, 1, 12)),
        weekday: Enum.flat_map(weekday, &expand_weekday_step/1)
    }

    if starred?(day) or starred?(weekday) do
      [cron_expr]
    else
      [%{cron_expr | weekday: [:*]}, %{cron_expr | day: [:*]}]
    end
  end

  # `:crontab` evaluates `*/n` as multiples of n, even in fields that start at 1.
  defp step_from({:/, :*, step}, first, last), do: {:/, {:-, first, last}, step}
  defp step_from(value, _first, _last), do: value

  # `:crontab` never matches Sunday as 0 in a step, so list the days instead.
  defp expand_weekday_step({:/, :*, step}), do: Enum.take_every(0..6, step)

  defp expand_weekday_step({:/, {:-, first, last}, step}) when first <= last,
    do: Enum.take_every(first..last, step)

  defp expand_weekday_step(value), do: [value]

  defp starred?([:* | _]), do: true
  defp starred?([{:/, :*, _step} | _]), do: true
  defp starred?(_values), do: false

  defp earliest(results) do
    case for {:ok, next_run} <- results, do: next_run do
      [] -> hd(results)
      next_runs -> {:ok, Enum.min(next_runs, DateTime)}
    end
  end

  defp shift_zone(datetime, time_zone, tz_db) do
    case DateTime.shift_zone(datetime, time_zone, tz_db) do
      {:ok, shifted} -> {:ok, shifted}
      {:error, :utc_only_time_zone_database} = error -> error
      {:error, _reason} -> {:error, :invalid_timezone}
    end
  end

  defp next_run(cron_expr, local_now, tz_db, now) do
    elapsed? = starred?(cron_expr.minute) or starred?(cron_expr.hour)
    search_naive = strict_after_naive(local_now, cron_expr.extended)

    next =
      find_strict_next_run(cron_expr, search_naive, elapsed?, local_now.time_zone, tz_db, now)

    case elapsed? && repeated_pass_length(local_now, tz_db) do
      length when is_integer(length) ->
        # Wall time is about to jump back, so also search the pass still to come.
        repeat_naive = NaiveDateTime.add(search_naive, -length, :second)

        earliest([
          next,
          find_strict_next_run(cron_expr, repeat_naive, true, local_now.time_zone, tz_db, now)
        ])

      _ ->
        next
    end
  end

  # Seconds until the same wall time occurs again, when `local_now` is in the first
  # pass of a repeated period.
  defp repeated_pass_length(local_now, tz_db) do
    case local_now |> DateTime.to_naive() |> DateTime.from_naive(local_now.time_zone, tz_db) do
      {:ambiguous, first, second} ->
        if DateTime.compare(first, local_now) == :eq, do: DateTime.diff(second, first)

      _ ->
        nil
    end
  end

  defp strict_after_naive(%DateTime{} = local_now, true) do
    local_now
    |> DateTime.to_naive()
    |> Map.put(:microsecond, {0, 0})
    |> NaiveDateTime.add(1, :second)
  end

  defp strict_after_naive(%DateTime{} = local_now, false) do
    local_now
    |> DateTime.to_naive()
    |> Map.merge(%{second: 0, microsecond: {0, 0}})
    |> NaiveDateTime.add(60, :second)
  end

  defp find_strict_next_run(cron_expr, search_naive, elapsed?, time_zone, tz_db, now) do
    with {:ok, candidate_naive} <- next_naive_run(cron_expr, search_naive),
         {:ok, local_dt} <-
           resolve_local_datetime(candidate_naive, elapsed?, time_zone, tz_db, now),
         {:ok, utc_dt} <- shift_zone(local_dt, "Etc/UTC", tz_db) do
      if DateTime.compare(utc_dt, now) == :gt do
        {:ok, utc_dt}
      else
        next_search = advance_naive(candidate_naive, cron_expr.extended)
        find_strict_next_run(cron_expr, next_search, elapsed?, time_zone, tz_db, now)
      end
    end
  end

  defp next_naive_run(cron_expr, search_naive) do
    case CronScheduler.get_next_run_date(cron_expr, search_naive) do
      {:ok, %NaiveDateTime{} = next_naive} -> {:ok, next_naive}
      {:error, _reason} -> {:error, :no_next_run}
    end
  end

  # Returning `now` makes the caller move on to the next candidate.
  defp resolve_local_datetime(naive_dt, elapsed?, time_zone, tz_db, now) do
    case DateTime.from_naive(naive_dt, time_zone, tz_db) do
      {:ok, dt} ->
        {:ok, dt}

      {:ambiguous, first, second} ->
        # A fixed time only runs on the first pass, so a late sweep cannot repeat it.
        if elapsed? and DateTime.compare(first, now) != :gt, do: {:ok, second}, else: {:ok, first}

      {:gap, _just_before, just_after} ->
        if elapsed?, do: {:ok, now}, else: {:ok, just_after}

      {:error, _reason} ->
        {:error, :invalid_timezone}
    end
  end

  defp advance_naive(naive_dt, true), do: NaiveDateTime.add(naive_dt, 1, :second)
  defp advance_naive(naive_dt, false), do: NaiveDateTime.add(naive_dt, 60, :second)
end
