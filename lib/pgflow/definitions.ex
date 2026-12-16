defmodule PgFlow.Definitions do
  @moduledoc """
  Typed operational reads for persisted PgFlow definitions and schedules.

  Definition statistics use an explicit 24-hour window. List queries page the
  stored definitions before aggregating runs and steps for only that page.

  Calculating `next_run_at` for a non-UTC `cron.timezone` requires the host
  application to configure an IANA-compatible `Calendar.TimeZoneDatabase`.
  When the database timezone cannot be resolved, `next_run_at` is `nil`.
  """

  import Ecto.Query

  alias PgFlow.Cron.{Backend, Expression}
  alias PgFlow.{CronSummary, DefinitionSummary}
  alias PgFlow.Queries.{Flows, Helpers}
  alias PgFlow.Schema.{CronSchedule, Dep, Flow, Run, Step}

  @default_limit 50

  @doc """
  Gets a stored flow definition with its 24-hour operational statistics.
  """
  @spec get_flow(module(), String.t()) ::
          {:ok, DefinitionSummary.t()} | {:error, :not_found}
  def get_flow(repo, flow_slug) when is_binary(flow_slug) do
    get_definition(repo, flow_slug, "flow")
  end

  @doc """
  Lists stored flow definitions in deterministic slug order.

  Supported options are `:cursor` and `:limit`.
  """
  @spec list_flows(module(), keyword()) :: {:ok, [DefinitionSummary.t()]}
  def list_flows(repo, opts \\ []), do: list_definitions(repo, "flow", opts)

  @doc """
  Counts stored flow definitions.
  """
  @spec count_flows(module()) :: {:ok, non_neg_integer()}
  def count_flows(repo), do: count_definitions(repo, "flow")

  @doc """
  Gets a step using its complete composite key.
  """
  @spec get_step(module(), String.t(), String.t()) :: {:ok, Step.t()} | {:error, :not_found}
  def get_step(repo, flow_slug, step_slug)
      when is_binary(flow_slug) and is_binary(step_slug) do
    case repo.one(
           from(step in Step,
             where: step.flow_slug == ^flow_slug and step.step_slug == ^step_slug
           )
         ) do
      %Step{} = step -> {:ok, step}
      nil -> {:error, :not_found}
    end
  end

  @doc """
  Lists every stored step for a flow in execution order.
  """
  @spec list_steps(module(), String.t()) :: {:ok, [Step.t()]}
  def list_steps(repo, flow_slug) when is_binary(flow_slug) do
    steps =
      Step
      |> where([step], step.flow_slug == ^flow_slug)
      |> order_by([step], asc: step.step_index, asc: step.step_slug)
      |> repo.all()

    {:ok, steps}
  end

  @doc """
  Lists dependency rows for a flow using the complete composite key.
  """
  @spec list_deps(module(), String.t()) :: {:ok, [Dep.t()]}
  def list_deps(repo, flow_slug) when is_binary(flow_slug) do
    deps =
      Dep
      |> where([dep], dep.flow_slug == ^flow_slug)
      |> order_by([dep], asc: dep.step_slug, asc: dep.dep_slug)
      |> repo.all()

    {:ok, deps}
  end

  @doc """
  Gets a stored job definition with its 24-hour operational statistics.
  """
  @spec get_job(module(), String.t()) :: {:ok, DefinitionSummary.t()} | {:error, :not_found}
  def get_job(repo, flow_slug) when is_binary(flow_slug) do
    get_definition(repo, flow_slug, "job")
  end

  @doc """
  Lists stored job definitions in deterministic slug order.

  Supported options are `:cursor` and `:limit`.
  """
  @spec list_jobs(module(), keyword()) :: {:ok, [DefinitionSummary.t()]}
  def list_jobs(repo, opts \\ []), do: list_definitions(repo, "job", opts)

  @doc """
  Counts stored job definitions.
  """
  @spec count_jobs(module()) :: {:ok, non_neg_integer()}
  def count_jobs(repo), do: count_definitions(repo, "job")

  @doc """
  Gets a scheduled definition with its stored schedule and operational data.

  Pass `:backend` to override automatic backend selection.
  """
  @spec get_cron(module(), String.t(), keyword()) :: {:ok, CronSummary.t()} | {:error, term()}
  def get_cron(repo, flow_slug, opts \\ []) when is_binary(flow_slug) do
    with {:ok, backend} <- resolve_backend(repo, opts),
         [record] <- cron_records(repo, backend, {:exact, flow_slug}, 1) do
      {:ok, record}
    else
      [] -> {:error, :not_found}
      {:error, reason} -> {:error, reason}
    end
  rescue
    error in [Postgrex.Error, DBConnection.ConnectionError] -> {:error, error}
  end

  @doc """
  Lists scheduled definitions in deterministic slug order.

  Supported options are `:cursor`, `:limit` and `:backend`.
  """
  @spec list_crons(module(), keyword()) :: {:ok, [CronSummary.t()]} | {:error, term()}
  def list_crons(repo, opts \\ []) do
    with {:ok, backend} <- resolve_backend(repo, opts) do
      limit = Helpers.positive_limit(opts, @default_limit)
      {:ok, cron_records(repo, backend, {:after, opts[:cursor]}, limit)}
    end
  rescue
    error in [Postgrex.Error, DBConnection.ConnectionError] -> {:error, error}
  end

  @doc """
  Counts scheduled PgFlow definitions on the selected `:backend`.
  """
  @spec count_crons(module(), keyword()) :: {:ok, non_neg_integer()} | {:error, term()}
  def count_crons(repo, opts \\ []) do
    case resolve_backend(repo, opts) do
      {:ok, :disabled} -> {:ok, 0}
      {:ok, backend} -> {:ok, repo.aggregate(cron_query(backend), :count, :flow_slug)}
      {:error, reason} -> {:error, reason}
    end
  rescue
    error in [Postgrex.Error, DBConnection.ConnectionError] -> {:error, error}
  end

  @doc """
  Registers or updates a recurring schedule and returns the backend used.

  ## Options

    * `:backend` - `:auto` (default), `:pg_cron`, `:elixir` or `:disabled`.
    * `:input` - JSON object passed to each run. Defaults to `%{}`.
    * `:active` - Enable the schedule immediately, resuming it if it was paused.
      Defaults to `true`.
    * `:timezone` - Elixir schedule timezone. Defaults to the repo's configured
      `:cron_timezone` or `"Etc/UTC"`. PostgreSQL uses its global `cron.timezone`.

  ## Examples

      PgFlow.Definitions.schedule(MyApp.Repo, :daily_report, "0 8 * * *", input: %{region: "east"})
  """
  @spec schedule(module(), atom() | String.t(), String.t(), keyword()) ::
          {:ok, :pg_cron | :elixir} | {:error, term()}
  def schedule(repo, flow_slug, expression, opts \\ []) do
    input = Keyword.get(opts, :input, %{})
    active = Keyword.get(opts, :active, true)
    timezone = Keyword.get_lazy(opts, :timezone, fn -> default_timezone(repo) end)

    with {:ok, backend, slug} <- write_target(repo, flow_slug, opts),
         :ok <- validate_schedule(input, active, timezone),
         :ok <- validate_expression(backend, expression, timezone) do
      args = [slug, expression, input, timezone, Atom.to_string(backend)]

      repo.transact(fn -> register_schedule(repo, backend, slug, active, args) end)
    end
  rescue
    error in [Postgrex.Error, DBConnection.ConnectionError] -> {:error, error}
  end

  @doc """
  Pauses or resumes a schedule on the selected `:backend`.

  Resuming an Elixir schedule skips occurrences missed while paused. On pg_cron,
  changing the state needs `EXECUTE` on `cron.alter_job`, which pg_cron does not
  grant to ordinary roles.

      PgFlow.Definitions.set_cron_active(MyApp.Repo, :daily_report, false)
  """
  @spec set_cron_active(module(), atom() | String.t(), boolean(), keyword()) ::
          :ok | {:error, term()}
  def set_cron_active(repo, flow_slug, active, opts \\ []) when is_boolean(active) do
    with {:ok, backend, slug} <- write_target(repo, flow_slug, opts),
         {:ok, _} <- repo.transact(fn -> update_active(repo, backend, slug, active) end) do
      :ok
    end
  rescue
    error in [Postgrex.Error, DBConnection.ConnectionError] -> {:error, error}
  end

  @doc """
  Removes a schedule from every available backend, even if its definition
  is missing. Pass `:backend` to remove it from that backend only. An absent
  schedule is a successful no-op.

  Only pg_cron entries owned by the current database role are removed.
  If another role's entry remains visible, returns `{:error, :not_owned}`.
  Row-level security on `cron.job` can hide other roles' schedules.

      PgFlow.Definitions.unschedule(MyApp.Repo, :daily_report)
  """
  @spec unschedule(module(), String.t() | atom(), keyword()) :: :ok | {:error, term()}
  def unschedule(repo, flow_slug, opts \\ []) do
    with {:ok, backend, slug} <- write_target(repo, flow_slug, opts),
         target = opts |> Keyword.get(:backend, :auto) |> Atom.to_string(),
         {:ok, _} <- repo.query("SELECT pgflow.unschedule_cron($1, $2)", [slug, target]) do
      if backend == :pg_cron, do: ensure_no_foreign_schedule(repo, "pgflow:#{slug}"), else: :ok
    end
  rescue
    error in [Postgrex.Error, DBConnection.ConnectionError] -> {:error, error}
  end

  defp resolve_backend(repo, opts), do: Backend.resolve(repo, Keyword.get(opts, :backend, :auto))

  defp write_target(repo, flow_slug, opts) do
    with {:ok, backend} when backend != :disabled <- resolve_backend(repo, opts),
         {:ok, slug} <- Helpers.cast_flow_slug(flow_slug),
         :ok <- Flows.validate_slug(repo, slug) do
      {:ok, backend, slug}
    else
      {:ok, :disabled} -> {:error, :cron_disabled}
      {:error, reason} -> {:error, reason}
    end
  end

  defp default_timezone(repo) do
    config = :persistent_term.get({PgFlow, :config}, [])
    if config[:repo] == repo, do: Keyword.get(config, :cron_timezone, "Etc/UTC"), else: "Etc/UTC"
  end

  defp validate_schedule(input, _, _) when not is_map(input), do: {:error, :invalid_input}

  defp validate_schedule(_, active, _) when not is_boolean(active),
    do: {:error, :invalid_active}

  defp validate_schedule(_, _, tz) when not is_binary(tz) or tz == "",
    do: {:error, :invalid_timezone}

  defp validate_schedule(_, _, _), do: :ok

  defp validate_expression(:elixir, expression, timezone) do
    with {:ok, _next} <- next_elixir_run(expression, timezone, DateTime.utc_now()), do: :ok
  end

  defp validate_expression(:pg_cron, expression, _timezone) do
    case Expression.parse(expression) do
      {:ok, _} -> :ok
      {:error, _} -> {:error, :invalid_cron_expression}
    end
  end

  defp next_elixir_run(expression, timezone, now) do
    case Expression.next_run_at(expression, timezone, now) do
      {:ok, next} ->
        {:ok, next}

      {:error, reason} when reason in [:invalid_timezone, :utc_only_time_zone_database] ->
        {:error, reason}

      {:error, _reason} ->
        {:error, :invalid_cron_expression}
    end
  end

  defp register_schedule(repo, backend, slug, active, args) do
    with {:ok, _} <-
           repo.query("SELECT pgflow.schedule_cron($1, $2, $3::jsonb, $4, $5)", args) do
      update_active(repo, backend, slug, active)
    end
  end

  defp update_active(repo, :pg_cron, slug, active) do
    job_name = "pgflow:#{slug}"

    sql = """
    SELECT jobid, active
    FROM cron.job
    WHERE jobname = $1 AND username = CURRENT_USER
    """

    case repo.query(sql, [job_name]) do
      {:ok, %{rows: []}} ->
        with :ok <- ensure_no_foreign_schedule(repo, job_name), do: {:error, :not_found}

      {:ok, %{rows: [[_job_id, ^active]]}} ->
        {:ok, :pg_cron}

      # pg_cron only lets roles granted EXECUTE call this, so skip it when possible.
      {:ok, %{rows: [[job_id, _active]]}} ->
        with {:ok, _} <- repo.query("SELECT cron.alter_job($1, active => $2)", [job_id, active]),
             do: {:ok, :pg_cron}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp update_active(repo, :elixir, slug, active) do
    query =
      from(s in CronSchedule,
        where: s.flow_slug == ^slug,
        lock: "FOR UPDATE",
        select: {s, fragment("now()")}
      )

    with {%CronSchedule{} = schedule, now} <- repo.one(query),
         {:ok, next} <- schedule_next_run(schedule, active, now) do
      repo.update_all(from(s in CronSchedule, where: s.flow_slug == ^slug),
        set: [active: active, next_run_at: next, updated_at: now]
      )

      {:ok, :elixir}
    else
      nil -> {:error, :not_found}
      {:error, reason} -> {:error, reason}
    end
  end

  defp schedule_next_run(%{active: true, next_run_at: %DateTime{} = next}, true, _now),
    do: {:ok, next}

  # Clearing the slot means resuming, by any path, starts from the next occurrence.
  defp schedule_next_run(_schedule, false, _now), do: {:ok, nil}

  defp schedule_next_run(schedule, true, now),
    do: next_elixir_run(schedule.cron_expression, schedule.timezone, now)

  defp ensure_no_foreign_schedule(repo, job_name) do
    case repo.query(
           "SELECT EXISTS(SELECT 1 FROM cron.job WHERE jobname = $1)",
           [job_name]
         ) do
      {:ok, %{rows: [[false]]}} -> :ok
      {:ok, %{rows: [[true]]}} -> {:error, :not_owned}
      {:error, reason} -> {:error, reason}
    end
  end

  defp get_definition(repo, flow_slug, flow_type) do
    query =
      Flow
      |> where([flow], flow.flow_slug == ^flow_slug)
      |> where([flow], fragment("COALESCE(?, 'flow') = ?", flow.flow_type, ^flow_type))

    case repo.one(query) do
      %Flow{} = flow -> {:ok, [flow] |> summarize_definitions(repo) |> hd()}
      nil -> {:error, :not_found}
    end
  end

  defp list_definitions(repo, flow_type, opts) do
    cursor = Keyword.get(opts, :cursor)
    limit = Helpers.positive_limit(opts, @default_limit)

    definitions =
      Flow
      |> where([flow], fragment("COALESCE(?, 'flow') = ?", flow.flow_type, ^flow_type))
      |> after_slug(cursor)
      |> order_by([flow], asc: flow.flow_slug)
      |> limit(^limit)
      |> repo.all()

    {:ok, summarize_definitions(definitions, repo)}
  end

  defp count_definitions(repo, flow_type) do
    count =
      Flow
      |> where([flow], fragment("COALESCE(?, 'flow') = ?", flow.flow_type, ^flow_type))
      |> repo.aggregate(:count, :flow_slug)

    {:ok, count}
  end

  defp after_slug(query, nil), do: query

  defp after_slug(query, cursor) when is_binary(cursor),
    do: where(query, [flow], flow.flow_slug > ^cursor)

  defp summarize_definitions([], _repo), do: []

  defp summarize_definitions(definitions, repo) do
    slugs = Enum.map(definitions, & &1.flow_slug)
    statistics = statistics_by_slug(repo, slugs)
    step_counts = step_counts_by_slug(repo, slugs)

    Enum.map(definitions, fn flow ->
      flow
      |> definition_attributes(
        Map.get(statistics, flow.flow_slug, empty_statistics()),
        Map.get(step_counts, flow.flow_slug, 0)
      )
      |> DefinitionSummary.new()
    end)
  end

  defp definition_attributes(flow, statistics, step_count) do
    statistics
    |> Map.put(:flow_slug, flow.flow_slug)
    |> Map.put(:flow_type, flow.flow_type || "flow")
    |> Map.put(:opt_max_attempts, flow.opt_max_attempts)
    |> Map.put(:opt_base_delay, flow.opt_base_delay)
    |> Map.put(:opt_timeout, flow.opt_timeout)
    |> Map.put(:step_count, step_count)
  end

  defp statistics_by_slug(repo, slugs) do
    started_after = Helpers.time_range_start(:last_24h)

    Run
    |> where([run], run.flow_slug in ^slugs and run.started_at > ^started_after)
    |> group_by([run], run.flow_slug)
    |> select([run], %{
      flow_slug: run.flow_slug,
      total_runs_24h: count(run.run_id),
      completed_runs_24h: fragment("COUNT(*) FILTER (WHERE ? = 'completed')", run.status),
      failed_runs_24h: fragment("COUNT(*) FILTER (WHERE ? = 'failed')", run.status),
      avg_duration_ms:
        type(
          fragment(
            "COALESCE(AVG(EXTRACT(EPOCH FROM (? - ?)) * 1000) FILTER (WHERE ? = 'completed'), 0)",
            run.completed_at,
            run.started_at,
            run.status
          ),
          :decimal
        ),
      p95_duration_ms:
        type(
          fragment(
            "COALESCE(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (? - ?)) * 1000) FILTER (WHERE ? = 'completed'), 0)",
            run.completed_at,
            run.started_at,
            run.status
          ),
          :float
        )
    })
    |> repo.all()
    |> Map.new(fn %{flow_slug: flow_slug} = statistics ->
      statistics = Map.put(statistics, :success_rate_24h, success_rate(statistics))
      {flow_slug, Map.delete(statistics, :flow_slug)}
    end)
  end

  defp step_counts_by_slug(repo, slugs) do
    Step
    |> where([step], step.flow_slug in ^slugs)
    |> group_by([step], step.flow_slug)
    |> select([step], {step.flow_slug, count(step.step_slug)})
    |> repo.all()
    |> Map.new()
  end

  defp success_rate(%{total_runs_24h: 0}), do: Decimal.new(0)

  defp success_rate(%{total_runs_24h: total, completed_runs_24h: completed}) do
    completed
    |> Decimal.new()
    |> Decimal.div(Decimal.new(total))
    |> Decimal.mult(Decimal.new(100))
    |> Decimal.round(1)
  end

  defp empty_statistics do
    %{
      total_runs_24h: 0,
      completed_runs_24h: 0,
      failed_runs_24h: 0,
      success_rate_24h: Decimal.new(0),
      avg_duration_ms: Decimal.new(0),
      p95_duration_ms: 0.0
    }
  end

  defp cron_query(:pg_cron) do
    from(f in Flow,
      join: job in "job",
      prefix: "cron",
      on: job.jobname == fragment("'pgflow:' || ?", f.flow_slug),
      select: %{
        cron_expression: job.schedule,
        is_active: coalesce(job.active, true),
        # Roles that cannot read the setting see no row, and so no next run time.
        timezone: fragment("(SELECT setting FROM pg_settings WHERE name = 'cron.timezone')"),
        next_run_at: type(^nil, :utc_datetime_usec)
      }
    )
  end

  defp cron_query(:elixir) do
    from(f in Flow,
      join: s in CronSchedule,
      on: s.flow_slug == f.flow_slug,
      select: %{
        cron_expression: s.cron_expression,
        is_active: s.active,
        timezone: s.timezone,
        next_run_at: s.next_run_at
      }
    )
  end

  defp cron_records(_repo, :disabled, _, _), do: []

  defp cron_records(repo, backend, filter, limit) do
    backend
    |> cron_query()
    |> filter_crons(filter)
    |> order_by([f], asc: f.flow_slug)
    |> limit(^limit)
    |> select_merge([f], %{
      flow_slug: f.flow_slug,
      flow_type: coalesce(f.flow_type, "flow"),
      opt_max_attempts: f.opt_max_attempts,
      opt_base_delay: f.opt_base_delay,
      opt_timeout: f.opt_timeout
    })
    |> repo.all()
    |> summarize_crons(repo)
  end

  defp filter_crons(query, {:exact, slug}), do: where(query, [f], f.flow_slug == ^slug)
  defp filter_crons(query, {:after, cursor}), do: after_slug(query, cursor)

  defp summarize_crons([], _repo), do: []

  defp summarize_crons(records, repo) do
    slugs = Enum.map(records, & &1.flow_slug)
    statistics = statistics_by_slug(repo, slugs)
    last_runs = last_runs_by_slug(repo, slugs)
    now = DateTime.utc_now()

    Enum.map(records, fn record ->
      record
      |> Map.merge(Map.get(statistics, record.flow_slug, empty_statistics()))
      |> Map.merge(
        Map.get(last_runs, record.flow_slug, %{last_run_at: nil, last_run_status: nil})
      )
      |> Map.delete(:timezone)
      |> Map.put(
        :next_run_at,
        record.next_run_at ||
          Expression.next_run_at_or_nil(record.cron_expression, record.timezone, now)
      )
      |> CronSummary.new()
    end)
  end

  defp last_runs_by_slug(repo, slugs) do
    Run
    |> where([run], run.flow_slug in ^slugs)
    |> distinct([run], run.flow_slug)
    |> order_by([run], asc: run.flow_slug, desc: run.started_at, desc: run.run_id)
    |> select([run], %{
      flow_slug: run.flow_slug,
      last_run_at: run.completed_at,
      last_run_status: run.status
    })
    |> repo.all()
    |> Map.new(fn %{flow_slug: flow_slug} = run -> {flow_slug, Map.delete(run, :flow_slug)} end)
  end
end
