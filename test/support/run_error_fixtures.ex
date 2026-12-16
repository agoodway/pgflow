defmodule PgFlow.RunErrorFixtures do
  @moduledoc false

  import Ecto.Query
  import PgFlow.IntegrationCase

  alias PgFlow.Schema.{Run, StepState, StepTask}
  alias PgFlow.TestRepo

  @doc """
  Creates runs with competing errors, each paired with its expected primary error.
  """
  @spec runs_with_errors() :: [{Ecto.UUID.t(), String.t() | nil}]
  def runs_with_errors do
    create_flow("error_order")
    add_step("error_order", "fanout", type: "map")
    add_step("error_order", "first")
    add_step("error_order", "second")
    add_step("error_order", "third")

    earlier = DateTime.add(DateTime.utc_now(), 1, :second)
    later = DateTime.add(earlier, 1, :second)

    states = new_run()
    skip(states, "fanout", "handler_failed", later)
    fail(states, "first", nil)
    fail(states, "second", earlier)
    fail(states, "third", later)
    task(states, 0, "failed", later)

    skipped = new_run()
    skip(skipped, "first", "condition_unmet", later)
    skip(skipped, "second", "handler_failed", earlier)
    task(skipped, 0, "failed", later)

    tasks = new_run()
    skip(tasks, "first", "condition_unmet", later)
    task(tasks, 0, "queued", nil)
    task(tasks, 1, "failed", earlier)
    task(tasks, 2, "failed", later)

    retry = new_run()
    task(retry, 0, "queued", nil)
    task(retry, 1, "started", earlier)
    task(retry, 2, "started", later)

    tied_states = new_run()
    fail(tied_states, "second", later)
    fail(tied_states, "first", later)

    tied_retries = new_run()
    task(tied_retries, 1, "queued", nil)
    task(tied_retries, 0, "queued", nil)

    blank = new_run()
    fail(blank, "first", later, " \n")
    task(blank, 0, "failed", earlier)

    completed = new_run()
    task(completed, 0, "failed", earlier)

    {1, _} =
      TestRepo.update_all(from(r in Run, where: r.run_id == ^completed),
        set: [status: "completed", completed_at: later, remaining_steps: 0]
      )

    [
      {tied_states, "failed first"},
      {tied_retries, "queued 0"},
      {blank, "failed 0"},
      {completed, nil},
      {states, "failed third"},
      {skipped, "handler_failed second"},
      {tasks, "failed 2"},
      {retry, "started 2"}
    ]
  end

  defp new_run, do: start_flow_run("error_order", [1, 2, 3])

  defp fail(id, slug, at, message \\ nil) do
    state(id, slug, status: "failed", failed_at: at, error_message: message || "failed #{slug}")
  end

  defp skip(id, slug, reason, at) do
    state(id, slug,
      status: "skipped",
      skipped_at: at,
      skip_reason: reason,
      remaining_tasks: nil,
      error_message: "#{reason} #{slug}"
    )
  end

  defp state(id, slug, attrs) do
    query = from(s in StepState, where: s.run_id == ^id and s.step_slug == ^slug)
    {1, _} = TestRepo.update_all(query, set: attrs)
  end

  defp task(id, index, status, at) do
    query =
      from(t in StepTask,
        where: t.run_id == ^id and t.step_slug == "fanout" and t.task_index == ^index
      )

    {1, _} =
      TestRepo.update_all(query,
        set: [
          status: status,
          started_at: at,
          failed_at: if(status == "failed", do: at),
          error_message: "#{status} #{index}"
        ]
      )
  end
end
