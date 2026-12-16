defmodule PgFlow.Runs do
  @moduledoc """
  Typed operational reads for PgFlow runs, states, and tasks.

  Every function receives the consumer repository explicitly so callers can
  use their configured repository and tests can use an isolated repository.
  Hosts that need SQL-level run-step progress can read the versioned
  `pgflow.step_progress` view.
  """

  import Ecto.Query

  alias Ecto.Adapters.SQL
  alias PgFlow.Queries.{Flows, Helpers}
  alias PgFlow.{RunHistoryCell, RunSummary}
  alias PgFlow.Schema.{Flow, Run, Step, StepState, StepTask}
  alias PgFlow.Type.JSON

  @default_limit 50

  @type queue_location :: :all | :live | :archive

  @doc """
  Gets a persisted run by UUID.
  """
  @spec get(module(), Ecto.UUID.t()) :: {:ok, Run.t()} | {:error, :invalid_id | :not_found}
  def get(repo, run_id) do
    with {:ok, run_id} <- Helpers.cast_uuid(run_id),
         %Run{} = run <- repo.get(Run, run_id) do
      {:ok, run}
    else
      nil -> {:error, :not_found}
      {:error, :invalid_id} = error -> error
    end
  end

  @doc """
  Gets a persisted run with its step states preloaded in deterministic order.
  """
  @spec get_with_states(module(), Ecto.UUID.t()) ::
          {:ok, Run.t()} | {:error, :invalid_id | :not_found}
  def get_with_states(repo, run_id) do
    with {:ok, run_id} <- Helpers.cast_uuid(run_id),
         %Run{} = run <- repo.one(run_with_states_query(run_id)) do
      {:ok, run}
    else
      nil -> {:error, :not_found}
      {:error, :invalid_id} = error -> error
    end
  end

  @doc """
  Lists run summaries in newest-first order.

  Supported options are:

    * `:flow_slug` - exact slug, list of slugs, or `{:not, value_or_list}`
    * `:status` - status atom/string, list, or `{:not, value_or_list}`
    * `:flow_type` - type atom/string, list, or `{:not, value_or_list}`
    * `:time_range` - named window (`:last_hour`, `:last_24h`, `:last_7d`, `:last_30d`)
    * `:started_after` / `:started_before` - inclusive `DateTime` bounds
    * `:input_contains` - JSONB containment (`@>`) against `run.input`
    * `:run_id_prefix` - case-insensitive UUID or UUID hex prefix (uses `runs_pkey` range scan)
    * `:error_contains` - case-insensitive literal substring match across step and task errors
    * `:flow_slug_contains` - case-insensitive literal substring match on `flow_slug`
    * `:step_slug_contains` - case-insensitive literal substring match on step slugs
    * `:payload_contains` - case-insensitive substring match against the JSON text of run
      input/output and step/task outputs. Requires `:started_after` or `:time_range`.
    * `:search` - unified free-text search across UUID prefix, `flow_slug`, step slugs,
      step/task error messages, and run input/output
    * `:cursor` / `:limit` - keyset pagination
    * `:offset` - number of matching runs to skip before loading summaries
    * `:timeout` - repository query timeout in milliseconds

  `:search` and `:error_contains` default to the 24 hours ending at `:started_before`
  or now. Other filters have no implicit time window. Unbounded `:payload_contains`
  returns `{:error, :missing_time_window}`. For `:flow_slug`,
  `:status`, and `:flow_type`, an empty list matches nothing and an empty
  exclusion list excludes nothing. Blank string values for text search options
  are ignored. Error matching includes errors of retries that later succeeded, which
  `error_message` on the summary leaves out.

  Payload matching, including the payload part of `:search`, reads PostgreSQL's JSON
  text. Quotes, backslashes and newlines appear there in escaped form, so write
  `say \\"hi\\"` to find `say "hi"`.
  """
  @spec list(module(), keyword()) ::
          {:ok, [RunSummary.t()]} | {:error, :invalid_id | :missing_time_window}
  def list(repo, opts \\ []) do
    with {:ok, cursor} <- Helpers.optional_uuid(Keyword.get(opts, :cursor)),
         {:ok, opts} <- search_window(opts) do
      summaries =
        opts
        |> run_summary_query(cursor)
        |> repo.all(Keyword.take(opts, [:timeout]))
        |> Enum.map(&RunSummary.new/1)

      {:ok, summaries}
    end
  end

  @doc """
  Counts runs matching the supplied filters.

  Count ignores pagination options and accepts the same filter options as
  `list/2`.
  """
  @spec count(module(), keyword()) :: {:ok, non_neg_integer()} | {:error, :missing_time_window}
  def count(repo, opts \\ []) do
    with {:ok, opts} <- search_window(opts) do
      count =
        from(run in Run, as: :run, join: flow in Flow, on: flow.flow_slug == run.flow_slug)
        |> apply_filters(opts)
        |> select([run], count(run.run_id))
        |> repo.one(Keyword.take(opts, [:timeout]))

      {:ok, count}
    end
  end

  @doc """
  Lists a run's persisted step states in execution order.
  """
  @spec list_step_states(module(), Ecto.UUID.t()) ::
          {:ok, [StepState.t()]} | {:error, :invalid_id}
  def list_step_states(repo, run_id) do
    with {:ok, run_id} <- Helpers.cast_uuid(run_id) do
      states =
        StepState
        |> where([state], state.run_id == ^run_id)
        |> order_by([state], asc_nulls_last: state.started_at, asc: state.step_slug)
        |> repo.all()

      {:ok, states}
    end
  end

  @doc """
  Lists every persisted task for a run in step and task-index order.
  """
  @spec list_run_tasks(module(), Ecto.UUID.t()) ::
          {:ok, [StepTask.t()]} | {:error, :invalid_id}
  def list_run_tasks(repo, run_id) do
    with {:ok, run_id} <- Helpers.cast_uuid(run_id) do
      tasks =
        StepTask
        |> where([task], task.run_id == ^run_id)
        |> order_by([task], asc: task.step_slug, asc: task.task_index)
        |> repo.all()

      {:ok, tasks}
    end
  end

  @doc """
  Lists all persisted tasks for a run step in task-index order.
  """
  @spec list_step_tasks(module(), Ecto.UUID.t(), String.t()) ::
          {:ok, [StepTask.t()]} | {:error, :invalid_id}
  def list_step_tasks(repo, run_id, step_slug) when is_binary(step_slug) do
    with {:ok, run_id} <- Helpers.cast_uuid(run_id) do
      tasks =
        StepTask
        |> where([task], task.run_id == ^run_id and task.step_slug == ^step_slug)
        |> order_by([task], asc: task.task_index)
        |> repo.all()

      {:ok, tasks}
    end
  end

  @doc """
  Gets one persisted task by run, step, and task index.
  """
  @spec get_step_task(module(), Ecto.UUID.t(), String.t(), non_neg_integer()) ::
          {:ok, StepTask.t()} | {:error, :invalid_id | :not_found}
  def get_step_task(repo, run_id, step_slug, task_index)
      when is_binary(step_slug) and is_integer(task_index) and task_index >= 0 do
    with {:ok, run_id} <- Helpers.cast_uuid(run_id),
         %StepTask{} = task <-
           repo.one(
             from(task in StepTask,
               where:
                 task.run_id == ^run_id and task.step_slug == ^step_slug and
                   task.task_index == ^task_index
             )
           ) do
      {:ok, task}
    else
      nil -> {:error, :not_found}
      {:error, :invalid_id} = error -> error
    end
  end

  @doc """
  Gets the adjacent run UUID in newest-first navigation order.

  `:next` selects the next older run and `:prev` selects the previous newer
  run. Timestamp ties are resolved by UUID.
  """
  @spec adjacent(module(), Ecto.UUID.t(), :next | :prev) ::
          {:ok, Ecto.UUID.t()} | {:error, :invalid_id | :invalid_direction | :not_found}
  def adjacent(repo, run_id, direction) when direction in [:next, :prev] do
    with {:ok, run_id} <- Helpers.cast_uuid(run_id),
         %Run{} = current <- repo.get(Run, run_id),
         adjacent_id when not is_nil(adjacent_id) <- repo.one(adjacent_query(current, direction)) do
      {:ok, adjacent_id}
    else
      nil -> {:error, :not_found}
      {:error, :invalid_id} = error -> error
    end
  end

  def adjacent(_repo, _run_id, _direction), do: {:error, :invalid_direction}

  @doc """
  Lists typed step-history cells for the most recent runs of a flow.

  The `:limit` option controls how many runs are included, not the number of
  returned cells.
  """
  @spec history(module(), String.t(), keyword()) :: {:ok, [RunHistoryCell.t()]}
  def history(repo, flow_slug, opts \\ []) when is_binary(flow_slug) do
    limit = Helpers.positive_limit(opts, @default_limit)

    recent_runs =
      from(run in Run,
        where: run.flow_slug == ^flow_slug,
        order_by: [desc: run.started_at, desc: run.run_id],
        limit: ^limit,
        select: %{run_id: run.run_id, started_at: run.started_at}
      )

    cells =
      from(run in subquery(recent_runs),
        left_join: state in StepState,
        on: state.run_id == run.run_id,
        order_by: [desc: run.started_at, desc: run.run_id, asc: state.step_slug],
        select: %{
          run_id: run.run_id,
          started_at: run.started_at,
          step_slug: state.step_slug,
          status: state.status,
          duration_ms:
            type(
              fragment(
                "CASE WHEN ? IS NULL THEN NULL ELSE EXTRACT(EPOCH FROM (COALESCE(?, ?, ?, NOW()) - ?)) * 1000 END",
                state.started_at,
                state.completed_at,
                state.skipped_at,
                state.failed_at,
                state.started_at
              ),
              :decimal
            )
        }
      )
      |> repo.all()
      |> Enum.map(&RunHistoryCell.new/1)

    {:ok, cells}
  end

  @doc """
  Counts durable PGMQ messages belonging to one or more run UUIDs.

  The count uses persisted `(queue_name, message_id)` pairs from
  `pgflow.step_tasks`, scoped to the requested flow slug. The `:location`
  option accepts `:all` (the default), `:live`, or `:archive`. Missing queues
  and an empty run-ID list both return `{:ok, 0}`.
  """
  @spec count_queue_messages(
          module(),
          String.t() | atom(),
          Ecto.UUID.t() | [Ecto.UUID.t()],
          keyword()
        ) ::
          {:ok, non_neg_integer()}
          | {:error, :invalid_id | :invalid_flow_slug | :invalid_location | term()}
  def count_queue_messages(repo, flow_slug, run_ids, opts \\ []) do
    database_result(fn ->
      with {:ok, flow_slug} <- Helpers.cast_flow_slug(flow_slug),
           {:ok, run_ids} <- normalize_run_ids(run_ids),
           {:ok, prefixes} <- queue_prefixes(Keyword.get(opts, :location, :all)) do
        count_queue_messages_for_ids(repo, prefixes, flow_slug, run_ids)
      end
    end)
  end

  defp count_queue_messages_for_ids(_repo, _prefixes, _flow_slug, []), do: {:ok, 0}

  defp count_queue_messages_for_ids(repo, prefixes, flow_slug, run_ids) do
    with :ok <- Flows.validate_slug(repo, flow_slug),
         {:ok, routes} <- task_queue_routes(repo, run_ids, flow_slug) do
      count_messages_in_routes(repo, prefixes, routes)
    end
  end

  @doc """
  Makes every queued task for a run immediately visible to workers.

  Visibility updates are grouped by each task's persisted `queue_name` and
  scoped to that task's `message_id`. An absent run or queue is a successful
  no-op.
  """
  @spec make_available(module(), Ecto.UUID.t()) ::
          :ok | {:error, :invalid_id | :invalid_flow_slug | term()}
  def make_available(repo, run_id) do
    database_result(fn -> make_available_by_id(repo, run_id) end)
  end

  @doc """
  Deletes a run's history: its lifecycle rows and its exact queue messages.

  Delegates to `pgflow.delete_run(uuid)` in one statement, so Elixir and
  SQL/Hasura callers share one implementation. The function locks the run,
  then every task row of the run, before touching any queue, which keeps it
  free of lock cycles with claims, stalled-task recovery, and pruning. Queue
  cleanup uses each task's persisted `(queue_name, message_id)` identity in
  both the live and archive tables, regardless of message age; a missing
  queue table is skipped. Workers, flow definitions, queues, and unrelated
  messages are left untouched.

  This is a cleanup operation for history that may be discarded. It does not
  interrupt a handler that is already running, and PgFlow has no per-run
  cancel or fail API: a handler finishing after the delete finds no task to
  complete.

  An absent run is a successful no-op. A run whose persisted flow slug fails
  PgFlow's slug rules returns `{:error, :invalid_flow_slug}` without deleting
  anything; other database errors, including deadlocks and constraint
  violations, are returned as `{:error, %Postgrex.Error{}}`.

  ## Examples

      :ok = PgFlow.Runs.delete(MyApp.Repo, run_id)
  """
  @spec delete(module(), Ecto.UUID.t()) ::
          :ok | {:error, :invalid_id | :invalid_flow_slug | term()}
  def delete(repo, run_id) do
    database_result(fn ->
      with {:ok, run_id} <- Helpers.cast_uuid(run_id) do
        repo
        |> SQL.query("SELECT pgflow.delete_run($1::text::uuid)", [run_id])
        |> delete_result()
      end
    end)
  end

  @invalid_flow_slug_sqlstate "PGF01"

  defp delete_result({:ok, _result}), do: :ok

  defp delete_result(
         {:error, %Postgrex.Error{postgres: %{pg_code: @invalid_flow_slug_sqlstate}}}
       ),
       do: {:error, :invalid_flow_slug}

  defp delete_result({:error, reason}), do: {:error, reason}

  defp database_result(fun) do
    fun.()
  rescue
    error in [Postgrex.Error, DBConnection.ConnectionError] -> {:error, error}
  end

  defp make_available_by_id(repo, run_id) do
    with {:ok, run_id} <- Helpers.cast_uuid(run_id),
         %Run{} = run <- repo.get(Run, run_id) do
      make_run_available(repo, run)
    else
      nil -> :ok
      {:error, :invalid_id} = error -> error
    end
  end

  defp make_run_available(repo, %Run{flow_slug: flow_slug, run_id: run_id}) do
    with :ok <- Flows.validate_slug(repo, flow_slug),
         {:ok, routes} <- task_queue_routes(repo, [run_id], flow_slug) do
      make_routes_available(repo, "q", routes)
    end
  end

  defp existing_queue_table(repo, prefix, queue_name) do
    case SQL.query(
           repo,
           "SELECT quote_ident(pgmq.format_table_name($1::text, $2::text))",
           [queue_name, prefix]
         ) do
      {:ok, %{rows: [[quoted_table_name]]}} ->
        find_queue_table(repo, ~s("pgmq".#{quoted_table_name}))

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp find_queue_table(repo, queue_table) do
    case SQL.query(repo, "SELECT to_regclass($1::text) IS NOT NULL", [queue_table]) do
      {:ok, %{rows: [[true]]}} -> {:ok, queue_table}
      {:ok, %{rows: [[false]]}} -> {:ok, nil}
      {:error, reason} -> {:error, reason}
    end
  end

  defp normalize_run_ids(run_ids) when is_list(run_ids) do
    run_ids
    |> Enum.reduce_while({:ok, []}, fn run_id, {:ok, cast_ids} ->
      case Helpers.cast_uuid(run_id) do
        {:ok, cast_id} -> {:cont, {:ok, [cast_id | cast_ids]}}
        {:error, :invalid_id} = error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, cast_ids} -> {:ok, cast_ids |> Enum.uniq() |> Enum.reverse()}
      {:error, :invalid_id} = error -> error
    end
  end

  defp normalize_run_ids(run_id) do
    case Helpers.cast_uuid(run_id) do
      {:ok, cast_id} -> {:ok, [cast_id]}
      {:error, :invalid_id} = error -> error
    end
  end

  defp queue_prefixes(:all), do: {:ok, ["q", "a"]}
  defp queue_prefixes(:live), do: {:ok, ["q"]}
  defp queue_prefixes(:archive), do: {:ok, ["a"]}
  defp queue_prefixes(_location), do: {:error, :invalid_location}

  defp task_queue_routes(repo, run_ids, flow_slug) do
    sql = """
    SELECT queue_name, array_agg(message_id) AS message_ids
    FROM pgflow.step_tasks
    WHERE run_id = ANY($1::text[]::uuid[])
      AND flow_slug = $2::text
      AND message_id IS NOT NULL
    GROUP BY queue_name
    """

    case SQL.query(repo, sql, [run_ids, flow_slug]) do
      {:ok, %{rows: rows}} ->
        {:ok, Enum.map(rows, fn [queue_name, message_ids] -> {queue_name, message_ids} end)}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp count_messages_in_routes(_repo, _prefixes, []), do: {:ok, 0}

  defp count_messages_in_routes(repo, prefixes, routes) do
    Enum.reduce_while(routes, {:ok, 0}, fn {queue_name, message_ids}, {:ok, acc} ->
      case count_route_messages(repo, prefixes, queue_name, message_ids) do
        {:ok, route_count} -> {:cont, {:ok, acc + route_count}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
  end

  defp count_route_messages(_repo, _prefixes, _queue_name, []), do: {:ok, 0}

  defp count_route_messages(repo, prefixes, queue_name, message_ids) do
    Enum.reduce_while(prefixes, {:ok, 0}, fn prefix, {:ok, acc} ->
      result =
        each_existing_route(repo, prefix, [{queue_name, message_ids}], fn table, ids ->
          SQL.query(repo, "SELECT count(*) FROM #{table} WHERE msg_id = ANY($1::bigint[])", [ids])
        end)

      case result do
        {:ok, results} ->
          {:cont, {:ok, acc + Enum.sum(for %{rows: [[count]]} <- results, do: count)}}

        {:error, reason} ->
          {:halt, {:error, reason}}
      end
    end)
  end

  defp make_routes_available(_repo, _prefix, []), do: :ok

  defp make_routes_available(repo, prefix, routes) do
    result =
      each_existing_route(repo, prefix, routes, fn table, ids ->
        SQL.query(
          repo,
          "UPDATE #{table} SET vt = clock_timestamp() WHERE msg_id = ANY($1::bigint[])",
          [ids]
        )
      end)

    route_result(result)
  end

  defp route_result({:ok, _}), do: :ok
  defp route_result({:error, _} = error), do: error

  defp each_existing_route(repo, prefix, routes, operation) do
    Enum.reduce_while(routes, {:ok, []}, fn {queue, ids}, {:ok, results} ->
      with {:ok, table} <- existing_queue_table(repo, prefix, queue),
           {:ok, result} <- apply_route_operation(table, ids, operation) do
        {:cont, {:ok, [result | results]}}
      else
        {:error, _} = error -> {:halt, error}
      end
    end)
  end

  defp apply_route_operation(nil, _ids, _operation), do: {:ok, nil}
  defp apply_route_operation(table, ids, operation), do: operation.(table, ids)

  defp run_with_states_query(run_id) do
    states_query =
      from(state in StepState, order_by: [asc_nulls_last: state.started_at, asc: state.step_slug])

    from(run in Run,
      where: run.run_id == ^run_id,
      preload: [step_states: ^states_query]
    )
  end

  defp run_summary_query(opts, cursor) do
    paginated_runs =
      from(run in Run, as: :run, join: flow in Flow, on: flow.flow_slug == run.flow_slug)
      |> apply_filters(opts)
      |> apply_cursor(cursor)
      |> order_by([run], desc: run.started_at, desc: run.run_id)
      |> limit(^Helpers.positive_limit(opts, @default_limit))
      |> offset(^Keyword.get(opts, :offset, 0))
      |> select([run, flow], %{
        run_id: run.run_id,
        flow_slug: run.flow_slug,
        flow_type: coalesce(flow.flow_type, "flow"),
        status: run.status,
        input: run.input,
        output: run.output,
        started_at: run.started_at,
        completed_at: run.completed_at,
        failed_at: run.failed_at
      })

    progress =
      from(state in StepState,
        where: state.run_id == parent_as(:run).run_id,
        select: %{
          total_steps: count(state.step_slug),
          completed_steps: filter(count(state.step_slug), state.status == "completed"),
          failed_steps: filter(count(state.step_slug), state.status == "failed"),
          skipped_steps: filter(count(state.step_slug), state.status == "skipped")
        }
      )

    state_error = latest_state_error_query()
    task_error = latest_task_error_query()

    from(run in subquery(paginated_runs),
      as: :run,
      left_lateral_join: progress in subquery(progress),
      on: true,
      left_lateral_join: state_error in subquery(state_error),
      on: true,
      order_by: [desc: run.started_at, desc: run.run_id],
      select: %{
        run_id: run.run_id,
        flow_slug: run.flow_slug,
        flow_type: run.flow_type,
        status: run.status,
        input: run.input,
        output: run.output,
        started_at: run.started_at,
        completed_at: run.completed_at,
        duration_ms:
          type(
            fragment(
              "EXTRACT(EPOCH FROM (COALESCE(?, ?, NOW()) - ?)) * 1000",
              run.completed_at,
              run.failed_at,
              run.started_at
            ),
            :decimal
          ),
        total_steps: coalesce(progress.total_steps, 0),
        completed_steps: coalesce(progress.completed_steps, 0),
        failed_steps: coalesce(progress.failed_steps, 0),
        skipped_steps: coalesce(progress.skipped_steps, 0),
        progress_percent:
          type(
            fragment(
              "CASE WHEN COALESCE(?, 0) > 0 THEN ROUND(((COALESCE(?, 0) + COALESCE(?, 0))::numeric / ?) * 100, 1) ELSE 0::numeric END",
              progress.total_steps,
              progress.completed_steps,
              progress.skipped_steps,
              progress.total_steps
            ),
            :decimal
          ),
        error_message: coalesce(state_error.error_message, subquery(task_error))
      }
    )
  end

  defp latest_state_error_query do
    from(state in StepState,
      where:
        state.run_id == parent_as(:run).run_id and
          not is_nil(state.error_message) and
          fragment("? ~ '\\S'", state.error_message) and
          (state.status == "failed" or state.skip_reason == "handler_failed"),
      order_by: [
        asc: fragment("CASE WHEN ? = 'failed' THEN 0 ELSE 1 END", state.status),
        desc_nulls_last: state.failed_at,
        desc_nulls_last: state.skipped_at,
        asc: state.step_slug
      ],
      limit: 1,
      select: %{error_message: state.error_message}
    )
  end

  defp latest_task_error_query do
    from(task in StepTask,
      where:
        parent_as(:run).status != "completed" and
          task.run_id == parent_as(:run).run_id and
          not is_nil(task.error_message) and
          fragment("? ~ '\\S'", task.error_message) and
          task.status != "completed",
      order_by: [
        asc: fragment("CASE WHEN ? = 'failed' THEN 0 ELSE 1 END", task.status),
        desc_nulls_last: task.failed_at,
        desc_nulls_last: task.started_at,
        asc: task.step_slug,
        asc: task.task_index
      ],
      limit: 1,
      select: task.error_message
    )
  end

  defp search_window(opts) do
    cond do
      opts[:started_after] || opts[:time_range] ->
        {:ok, opts}

      normalize_search_term(opts[:payload_contains]) ->
        {:error, :missing_time_window}

      normalize_search_term(opts[:search]) || normalize_search_term(opts[:error_contains]) ->
        start = DateTime.add(opts[:started_before] || DateTime.utc_now(), -24, :hour)
        {:ok, Keyword.put(opts, :started_after, start)}

      true ->
        {:ok, opts}
    end
  end

  defp apply_filters(query, opts) do
    query
    |> filter_started_after(
      Keyword.get(opts, :started_after),
      Keyword.get(opts, :time_range)
    )
    |> filter_started_before(Keyword.get(opts, :started_before))
    |> filter_flow_slug(Keyword.get(opts, :flow_slug))
    |> filter_status(Keyword.get(opts, :status))
    |> filter_flow_type(Keyword.get(opts, :flow_type))
    |> filter_input(Keyword.get(opts, :input_contains))
    |> filter_run_id_prefix(Keyword.get(opts, :run_id_prefix))
    |> filter_text(opts)
  end

  defp filter_started_after(query, %DateTime{} = started_after, _time_range) do
    where(query, [run], run.started_at >= ^started_after)
  end

  defp filter_started_after(query, nil, nil), do: query

  defp filter_started_after(query, nil, time_range) do
    started_after = Helpers.time_range_start(time_range)
    where(query, [run], run.started_at > ^started_after)
  end

  defp filter_started_before(query, nil), do: query

  defp filter_started_before(query, %DateTime{} = started_before) do
    where(query, [run], run.started_at <= ^started_before)
  end

  defp filter_flow_slug(query, nil), do: query
  defp filter_flow_slug(query, []), do: where(query, false)

  defp filter_flow_slug(query, {:not, excluded}) do
    excluded = excluded_values(excluded)
    where(query, [run], run.flow_slug not in ^excluded)
  end

  defp filter_flow_slug(query, flow_slugs) when is_list(flow_slugs),
    do: where(query, [run], run.flow_slug in ^flow_slugs)

  defp filter_flow_slug(query, flow_slug), do: where(query, [run], run.flow_slug == ^flow_slug)

  defp filter_status(query, nil), do: query
  defp filter_status(query, []), do: where(query, false)

  defp filter_status(query, {:not, excluded}) do
    excluded = excluded_values(excluded)
    where(query, [run], run.status not in ^excluded)
  end

  defp filter_status(query, statuses) when is_list(statuses) do
    statuses = Enum.map(statuses, &Helpers.status_to_string/1)
    where(query, [run], run.status in ^statuses)
  end

  defp filter_status(query, status) do
    where(query, [run], run.status == ^Helpers.status_to_string(status))
  end

  defp filter_flow_type(query, nil), do: query
  defp filter_flow_type(query, []), do: where(query, false)

  defp filter_flow_type(query, {:not, excluded}) do
    excluded = excluded_values(excluded)
    where(query, [_run, flow], coalesce(flow.flow_type, "flow") not in ^excluded)
  end

  defp filter_flow_type(query, flow_types) when is_list(flow_types) do
    flow_types = Enum.map(flow_types, &Helpers.status_to_string/1)
    where(query, [_run, flow], coalesce(flow.flow_type, "flow") in ^flow_types)
  end

  defp filter_flow_type(query, flow_type) do
    flow_type = Helpers.status_to_string(flow_type)
    where(query, [_run, flow], coalesce(flow.flow_type, "flow") == ^flow_type)
  end

  defp excluded_values(values), do: values |> List.wrap() |> Enum.map(&Helpers.status_to_string/1)

  defp filter_input(query, nil), do: query

  defp filter_input(query, input_contains) do
    where(query, [run], fragment("? @> ?", run.input, type(^input_contains, JSON)))
  end

  defp filter_run_id_prefix(query, prefix) do
    case normalize_search_term(prefix) do
      nil ->
        query

      term ->
        case Helpers.uuid_prefix_bounds(term) do
          {:exact, uuid} ->
            where(query, [run], run.run_id == ^uuid)

          {:range, min_uuid, max_uuid} ->
            where(query, [run], run.run_id >= ^min_uuid and run.run_id <= ^max_uuid)

          :error ->
            where(query, false)
        end
    end
  end

  defp filter_text(query, opts) do
    scope = select(query, [run], run.run_id)

    query
    |> filter_flow_slug_contains(like_pattern(opts[:flow_slug_contains]))
    |> filter_matches(scope, like_pattern(opts[:step_slug_contains]), &step_matches/2)
    |> filter_matches(scope, like_pattern(opts[:error_contains]), &error_matches/2)
    |> filter_matches(scope, like_pattern(opts[:payload_contains]), &payload_matches/2)
    |> filter_matches(scope, normalize_search_term(opts[:search]), &search_matches/2)
  end

  defp filter_matches(query, _scope, nil, _matches), do: query

  defp filter_matches(query, scope, term, matches) do
    ids = matches.(scope, term)
    where(query, [run], run.run_id in subquery(ids))
  end

  defp filter_flow_slug_contains(query, nil), do: query

  defp filter_flow_slug_contains(query, pattern) do
    where(query, [_run, flow], ilike(flow.flow_slug, ^pattern))
  end

  defp step_matches(query, pattern) do
    from([run] in query,
      join: step in Step,
      on: step.flow_slug == run.flow_slug,
      join: state in StepState,
      on: state.run_id == run.run_id and state.step_slug == step.step_slug,
      where: ilike(step.step_slug, ^pattern)
    )
  end

  defp search_matches(scope, term) do
    pattern = like_pattern(term)
    flows = filter_flow_slug_contains(scope, pattern)
    steps = step_matches(scope, pattern)
    errors = error_matches(scope, pattern)
    payloads = run_payload_matches(scope, pattern)

    scope
    |> filter_run_id_prefix(term)
    |> union_all(^flows)
    |> union_all(^steps)
    |> union_all(^errors)
    |> union_all(^payloads)
  end

  defp error_matches(scope, pattern) do
    states = error_matches(scope, StepState, pattern)
    tasks = error_matches(scope, StepTask, pattern)
    union_all(states, ^tasks)
  end

  defp error_matches(scope, schema, pattern) do
    from([run] in scope,
      join: item in ^schema,
      on: item.run_id == run.run_id,
      where: not is_nil(item.error_message) and ilike(item.error_message, ^pattern)
    )
  end

  defp run_payload_matches(scope, pattern) do
    where(
      scope,
      [run],
      ilike(fragment("?::text", run.input), ^pattern) or
        ilike(fragment("?::text", run.output), ^pattern)
    )
  end

  defp payload_matches(scope, pattern) do
    states = output_matches(scope, StepState, pattern)
    tasks = output_matches(scope, StepTask, pattern)

    scope
    |> run_payload_matches(pattern)
    |> union_all(^states)
    |> union_all(^tasks)
  end

  defp output_matches(scope, schema, pattern) do
    from([run] in scope,
      join: item in ^schema,
      on: item.run_id == run.run_id,
      where: not is_nil(item.output) and ilike(fragment("?::text", item.output), ^pattern)
    )
  end

  defp like_pattern(term) do
    case normalize_search_term(term) do
      nil -> nil
      normalized -> "%#{Helpers.escape_like(normalized)}%"
    end
  end

  defp normalize_search_term(term) when is_binary(term) do
    case String.trim(term) do
      "" -> nil
      trimmed -> trimmed
    end
  end

  defp normalize_search_term(_term), do: nil

  defp apply_cursor(query, nil), do: query

  defp apply_cursor(query, cursor) do
    cursor_query =
      from(run in Run, where: run.run_id == ^cursor, select: {run.started_at, run.run_id})

    where(
      query,
      [run],
      fragment("(?, ?) < (?)", run.started_at, run.run_id, subquery(cursor_query))
    )
  end

  defp adjacent_query(%Run{run_id: run_id, started_at: started_at}, :next) do
    from(run in Run,
      where:
        fragment(
          "(?, ?) < (?, ?)",
          run.started_at,
          run.run_id,
          ^started_at,
          type(^run_id, :binary_id)
        ),
      order_by: [desc: run.started_at, desc: run.run_id],
      limit: 1,
      select: run.run_id
    )
  end

  defp adjacent_query(%Run{run_id: run_id, started_at: started_at}, :prev) do
    from(run in Run,
      where:
        fragment(
          "(?, ?) > (?, ?)",
          run.started_at,
          run.run_id,
          ^started_at,
          type(^run_id, :binary_id)
        ),
      order_by: [asc: run.started_at, asc: run.run_id],
      limit: 1,
      select: run.run_id
    )
  end
end
