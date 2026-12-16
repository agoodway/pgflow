defmodule PgFlow.Cron.Sweep do
  @moduledoc false

  require Logger

  alias PgFlow.Client
  alias PgFlow.Cron.{Backend, Expression}
  alias PgFlow.Queries.Flows

  # Select candidates without holding locks across the batch. Recheck eligibility
  # under a row lock in each transaction, including any edits since selection.
  # Slugs that failed earlier go last, so they cannot fill every batch.
  @candidates """
  WITH ignored AS (
    SELECT * FROM unnest($3::text[], $4::timestamptz[]) AS i(flow_slug, updated_at)
  )
  (SELECT flow_slug FROM pgflow.cron_schedules
   WHERE active AND next_run_at IS NULL
     AND (flow_slug, updated_at) NOT IN (SELECT * FROM ignored)
   ORDER BY flow_slug LIMIT $2)
  UNION ALL
  (SELECT flow_slug FROM pgflow.cron_schedules
   WHERE active AND next_run_at <= COALESCE($1::timestamptz, now())
   ORDER BY flow_slug = ANY($5::text[]), next_run_at, flow_slug LIMIT $2)
  """

  # Each claim reads a fresh clock, so a slow batch cannot advance to a past slot.
  @claim """
  SELECT cron_expression, timezone, input, next_run_at, updated_at,
    COALESCE($2::timestamptz, now())
  FROM pgflow.cron_schedules
  WHERE active AND flow_slug = $1
    AND (next_run_at IS NULL OR next_run_at <= COALESCE($2::timestamptz, now()))
  FOR UPDATE SKIP LOCKED
  """

  @advance """
  UPDATE pgflow.cron_schedules SET next_run_at = $2, updated_at = now()
  WHERE flow_slug = $1
  """

  @clear_due "UPDATE pgflow.cron_schedules SET next_run_at = NULL WHERE flow_slug = $1"

  @record_run """
  UPDATE pgflow.cron_schedules SET next_run_at = $2, last_run_at = $3,
    last_run_id = $4, updated_at = now()
  WHERE flow_slug = $1
  """

  @next_due """
  SELECT MIN(next_run_at), now() FROM pgflow.cron_schedules
  WHERE active AND next_run_at IS NOT NULL AND flow_slug <> ALL($1::text[])
  """

  @doc false
  @spec run(module(), keyword()) :: {:ok, map()} | {:error, term()}
  def run(repo, opts), do: Backend.rescue_unavailable(fn -> sweep(repo, opts) end)

  defp sweep(repo, opts) do
    ignored = Keyword.get(opts, :skip_unschedulable, %{})
    limit = Keyword.get(opts, :batch_limit, 50)

    now = Keyword.get(opts, :now)
    failed = Keyword.get(opts, :failed, [])
    {slugs, timestamps} = Enum.unzip(ignored)
    candidates = repo.query!(@candidates, [now, limit, slugs, timestamps, failed]).rows

    initial = %{
      initialized: 0,
      triggered: 0,
      skipped: 0,
      ignored: ignored,
      failed: failed,
      error: nil
    }

    result =
      Enum.reduce(candidates, initial, fn [slug], acc ->
        repo
        |> process_row(slug, now)
        |> record(repo, slug, %{acc | failed: acc.failed -- [slug]})
      end)

    [[next_due_at, db_now]] = repo.query!(@next_due, [result.failed]).rows
    {:ok, Map.merge(result, %{next_due_at: next_due_at, db_now: db_now})}
  end

  defp process_row(repo, slug, now) do
    repo.transaction(fn ->
      case repo.query!(@claim, [slug, now]).rows do
        [] ->
          :unavailable

        [row] ->
          process_locked_row(repo, slug, row)
      end
    end)
  rescue
    error in [Postgrex.Error, DBConnection.ConnectionError] -> {:error, error}
  end

  defp process_locked_row(repo, slug, [expression, timezone, input, due, updated, now]) do
    case Expression.next_run_at(expression, timezone, now) do
      {:ok, next} ->
        advance(repo, slug, due, input, now, next)

      {:error, reason} ->
        if due, do: repo.query!(@clear_due, [slug])
        {:invalid, updated, reason}
    end
  end

  defp advance(repo, slug, nil, _input, _now, next) do
    repo.query!(@advance, [slug, next])
    :initialized
  end

  defp advance(repo, slug, _due, input, now, next) do
    case Flows.start_flow_with_run(repo, slug, input) do
      {:ok, id, snapshot} ->
        repo.query!(@record_run, [slug, next, now, Ecto.UUID.dump!(id)])
        {:triggered, id, snapshot}

      {:error, {:flow_not_compiled, _} = reason} ->
        repo.query!(@advance, [slug, next])
        {:skipped, reason}

      {:error, reason} ->
        repo.rollback(reason)
    end
  end

  defp record({:ok, :unavailable}, _, _, acc), do: acc

  defp record({:ok, :initialized}, _, slug, acc) do
    %{acc | initialized: acc.initialized + 1, ignored: Map.delete(acc.ignored, slug)}
  end

  defp record({:ok, {:triggered, id, snapshot}}, repo, slug, acc) do
    Client.emit_run_started(repo, slug, id, snapshot)
    emit(:triggered, %{flow_slug: slug, run_id: id})
    %{acc | triggered: acc.triggered + 1}
  end

  defp record({:ok, {:invalid, updated, reason}}, _, slug, acc) do
    report_error(slug, reason)
    %{acc | skipped: acc.skipped + 1, ignored: Map.put(acc.ignored, slug, updated)}
  end

  defp record({:ok, {:skipped, reason}}, _, slug, acc) do
    report_error(slug, reason)
    %{acc | skipped: acc.skipped + 1}
  end

  defp record({:error, reason}, _, slug, acc) do
    report_error(slug, reason)
    %{acc | error: reason, failed: [slug | acc.failed]}
  end

  defp report_error(slug, reason) do
    Logger.warning("Cron schedule #{slug} could not run: #{inspect(error_code(reason))}")
    # Database errors can quote run input, so only the code leaves this module.
    emit(:error, %{flow_slug: slug, reason: error_code(reason)})
  end

  defp error_code(%Postgrex.Error{postgres: %{code: code}}), do: code
  defp error_code(reason), do: reason

  defp emit(event, metadata) do
    :telemetry.execute([:pgflow, :cron, event], %{system_time: System.system_time()}, metadata)
  end
end
