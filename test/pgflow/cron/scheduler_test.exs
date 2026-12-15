defmodule PgFlow.Cron.SchedulerTest do
  use ExUnit.Case

  import PgFlow.IntegrationCase, only: [create_simple_flow: 2]

  alias Ecto.Adapters.SQL.Sandbox
  alias PgFlow.Cron.{Backend, Scheduler}
  alias PgFlow.TestRepo

  @moduletag :integration
  @now ~U[2026-12-15 12:00:05Z]
  @next ~U[2026-12-15 13:00:00.000000Z]

  setup do
    Sandbox.mode(TestRepo, :auto)
    TestRepo.query!("SELECT pgflow_tests.reset_db()")
    cached = Backend.get_cached(TestRepo)

    on_exit(fn ->
      if cached, do: Backend.put_cached(TestRepo, cached), else: Backend.clear_cached(TestRepo)
      TestRepo.query!("SELECT pgflow_tests.reset_db()")
      Sandbox.mode(TestRepo, :manual)
    end)

    :ok
  end

  describe "run_due/2" do
    test "initializes SQL schedules strictly after the current slot without starting a run" do
      schedule()

      assert {:ok, %{initialized: 1, triggered: 0, next_due_at: @next}} =
               Scheduler.run_due(TestRepo, now: ~U[2026-12-15 12:00:00Z])

      assert runs() == []
    end

    test "fires once after downtime, records the run and emits both events" do
      due()

      ref =
        :telemetry_test.attach_event_handlers(self(), [
          [:pgflow, :run, :started],
          [:pgflow, :cron, :triggered]
        ])

      assert {:ok, %{triggered: 1, next_due_at: @next}} = Scheduler.run_due(TestRepo, now: @now)
      assert {:ok, %{triggered: 0}} = Scheduler.run_due(TestRepo, now: @now)
      assert [[id, %{"source" => "cron"}]] = runs()

      assert [[^id, at]] =
               TestRepo.query!("SELECT last_run_id::text, last_run_at FROM pgflow.cron_schedules").rows

      assert DateTime.compare(at, @now) == :eq
      assert_received {[:pgflow, :run, :started], ^ref, _, %{run_id: ^id}}
      assert_received {[:pgflow, :cron, :triggered], ^ref, _, %{run_id: ^id}}
    end

    test "inactive rows are ignored" do
      due()
      TestRepo.query!("UPDATE pgflow.cron_schedules SET active = false")
      assert {:ok, %{triggered: 0, next_due_at: nil}} = Scheduler.run_due(TestRepo, now: @now)
      assert runs() == []
    end

    test "concurrent sweeps create one run on separate connections" do
      due()
      parent = self()

      tasks =
        for _ <- 1..5 do
          Task.async(fn ->
            send(parent, :ready)
            assert_receive :go, 5000
            {:ok, result} = Scheduler.run_due(TestRepo, now: @now)
            result.triggered
          end)
        end

      for _ <- tasks, do: assert_receive(:ready, 5000)
      for task <- tasks, do: send(task.pid, :go)
      assert Enum.sum(Task.await_many(tasks)) == 1
      assert length(runs()) == 1
    end

    test "leaves rows claimed by another connection alone" do
      due()

      TestRepo.transaction(fn ->
        TestRepo.query!("SELECT flow_slug FROM pgflow.cron_schedules FOR UPDATE")
        task = Task.async(fn -> Scheduler.run_due(TestRepo, now: @now) end)
        assert {:ok, %{triggered: 0}} = Task.await(task)
      end)

      assert {:ok, %{triggered: 1}} = Scheduler.run_due(TestRepo, now: @now)
    end

    test "missing flow advances without retrying the same slot" do
      schedule()
      mark_due()
      assert {:ok, %{skipped: 1, next_due_at: @next}} = Scheduler.run_due(TestRepo, now: @now)
      assert {:ok, %{skipped: 0}} = Scheduler.run_due(TestRepo, now: @now)
    end

    test "rollback undoes both starting and advancing the run" do
      due()

      TestRepo.query!(
        "ALTER TABLE pgflow.cron_schedules ADD CONSTRAINT no_run CHECK(last_run_id IS NULL)"
      )

      try do
        assert {:error, %Postgrex.Error{}} = Scheduler.run_due(TestRepo, now: @now)
        assert runs() == []
      after
        TestRepo.query!("ALTER TABLE pgflow.cron_schedules DROP CONSTRAINT no_run")
      end

      assert {:ok, %{triggered: 1}} = Scheduler.run_due(TestRepo, now: @now)
    end

    test "skips unsupported expressions until edited" do
      schedule("@reboot")
      pid = start_scheduler(:elixir)
      assert Scheduler.status(pid).state == :active
      ref = :telemetry_test.attach_event_handlers(self(), [[:pgflow, :cron, :error]])
      assert {:ok, 0} = Scheduler.tick(pid)
      refute_received {[:pgflow, :cron, :error], ^ref, _, _}
      schedule("invalid")
      assert {:ok, 0} = Scheduler.tick(pid)
      assert_received {[:pgflow, :cron, :error], ^ref, _, %{reason: :invalid_expression}}
      schedule()
      assert {:ok, 0} = Scheduler.tick(pid)

      assert [[%DateTime{}]] =
               TestRepo.query!("SELECT next_run_at FROM pgflow.cron_schedules").rows
    end
  end

  describe "supervision" do
    test "retries backend resolution when the repo has not started" do
      pid =
        start_supervised!(
          {Scheduler, repo: PgFlow.Test.UnavailableRepo, cron_backend: :auto, name: nil}
        )

      assert %{state: :resolving, resolved_backend: nil} = Scheduler.status(pid)
    end

    test "auto probes again at boot and leaves Elixir schedules alone on pg_cron" do
      Backend.put_cached(TestRepo, :elixir)
      due()
      pid = start_scheduler(:auto)
      assert %{state: :idle, resolved_backend: :pg_cron} = Scheduler.status(pid)
      assert {:ok, 0} = Scheduler.tick(pid)
      assert runs() == []
    end

    test "Elixir mode starts sweeping and tolerates unexpected messages" do
      due()
      pid = start_scheduler(:elixir)
      send(pid, :unexpected)
      assert %{state: :active, resolved_backend: :elixir} = Scheduler.status(pid)
      assert length(runs()) == 1
    end

    test "only automatic and Elixir modes add a scheduler child" do
      for backend <- [:auto, :elixir, :pg_cron, :disabled] do
        {:ok, {_, children}} = PgFlow.Supervisor.init(repo: TestRepo, cron_backend: backend)
        assert Enum.any?(children, &(&1.id == Scheduler)) == backend in [:auto, :elixir]
        if backend in [:pg_cron, :disabled], do: assert(Backend.get_cached(TestRepo) == backend)
      end
    end
  end

  defp start_scheduler(backend) do
    start_supervised!({Scheduler, repo: TestRepo, cron_backend: backend, name: nil})
  end

  defp schedule(expression \\ "0 * * * *") do
    TestRepo.query!("SELECT pgflow.schedule_cron('sched', $1, $2::jsonb, 'Etc/UTC', 'elixir')", [
      expression,
      %{"source" => "cron"}
    ])
  end

  defp due do
    create_simple_flow("sched", [%{slug: "step", deps: []}])
    schedule()
    mark_due()
  end

  defp mark_due,
    do: TestRepo.query!("UPDATE pgflow.cron_schedules SET next_run_at = '2020-12-15 07:00:00Z'")

  defp runs, do: TestRepo.query!("SELECT run_id::text, input FROM pgflow.runs").rows
end
