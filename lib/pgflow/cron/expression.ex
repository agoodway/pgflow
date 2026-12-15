defmodule PgFlow.Cron.Expression do
  @moduledoc """
  Cron expression parsing and timezone-aware next-run calculation.

  Centralizes `:crontab` next-run logic shared between `PgFlow.Definitions` and
  `PgFlow.Cron.Scheduler`. Always returns a UTC `DateTime` strictly after the
  reference timestamp `now`, and handles DST gaps and ambiguities explicitly.
  """

  alias Crontab.CronExpression
  alias Crontab.CronExpression.Parser, as: CronParser
  alias Crontab.Scheduler, as: CronScheduler

  @type next_run_error ::
          :invalid_expression
          | :reboot_unsupported
          | :invalid_timezone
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
  configured `Calendar.get_time_zone_database/0`, resolves DST gaps to the first
  valid instant after the gap and ambiguous wall times to the earliest occurrence
  strictly after `now`, and converts the result back to `"Etc/UTC"`.

  ## Returns

    * `{:ok, next_run_at}` - Next occurrence in `"Etc/UTC"`, guaranteed strictly after `now`
    * `{:error, :invalid_expression}` - `expression` is `nil` or cannot be parsed
    * `{:error, :reboot_unsupported}` - `expression` is `"@reboot"`
    * `{:error, :invalid_timezone}` - `time_zone` is invalid or cannot be resolved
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

    with {:ok, cron_expr} <- parse_expression(expression),
         {:ok, local_now} <- shift_zone(now, normalized_tz, tz_db) do
      start_naive = strict_after_naive(local_now, cron_expr.extended)
      find_strict_next_run(cron_expr, start_naive, normalized_tz, tz_db, now)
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

  defp parse_expression(expression) do
    case CronParser.parse(expression) do
      {:ok, %CronExpression{reboot: true}} -> {:error, :reboot_unsupported}
      {:ok, %CronExpression{} = cron_expr} -> {:ok, cron_expr}
      {:error, _reason} -> {:error, :invalid_expression}
    end
  end

  defp shift_zone(datetime, time_zone, tz_db) do
    case DateTime.shift_zone(datetime, time_zone, tz_db) do
      {:ok, shifted} -> {:ok, shifted}
      {:error, _reason} -> {:error, :invalid_timezone}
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

  defp find_strict_next_run(cron_expr, search_naive, time_zone, tz_db, now) do
    with {:ok, candidate_naive} <- next_naive_run(cron_expr, search_naive),
         {:ok, local_dt} <- resolve_local_datetime(candidate_naive, time_zone, tz_db, now),
         {:ok, utc_dt} <- shift_zone(local_dt, "Etc/UTC", tz_db) do
      if DateTime.compare(utc_dt, now) == :gt do
        {:ok, utc_dt}
      else
        next_search = advance_naive(candidate_naive, cron_expr.extended)
        find_strict_next_run(cron_expr, next_search, time_zone, tz_db, now)
      end
    end
  end

  defp next_naive_run(cron_expr, search_naive) do
    case CronScheduler.get_next_run_date(cron_expr, search_naive) do
      {:ok, %NaiveDateTime{} = next_naive} -> {:ok, next_naive}
      {:error, _reason} -> {:error, :no_next_run}
    end
  end

  defp resolve_local_datetime(naive_dt, time_zone, tz_db, now) do
    case DateTime.from_naive(naive_dt, time_zone, tz_db) do
      {:ok, dt} ->
        {:ok, dt}

      {:ambiguous, first, second} ->
        if DateTime.compare(first, now) == :gt, do: {:ok, first}, else: {:ok, second}

      {:gap, _just_before, just_after} ->
        {:ok, just_after}

      {:error, _reason} ->
        {:error, :invalid_timezone}
    end
  end

  defp advance_naive(naive_dt, true), do: NaiveDateTime.add(naive_dt, 1, :second)
  defp advance_naive(naive_dt, false), do: NaiveDateTime.add(naive_dt, 60, :second)
end
