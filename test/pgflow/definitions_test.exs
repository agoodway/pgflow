defmodule PgFlow.DefinitionsTest do
  use PgFlow.IntegrationCase

  alias Ecto.Adapters.SQL.Sandbox
  alias PgFlow.Cron.Backend
  alias PgFlow.{CronSummary, Definitions, DefinitionSummary}
  alias PgFlow.Schema.{Dep, Step}

  describe "stored flow and step definitions" do
    test "returns typed summaries, complete steps, and explicit dependency rows" do
      create_flow("definitions_test_flow")

      TestRepo.query!("""
      UPDATE pgflow.flows
      SET opt_max_attempts = 7, opt_base_delay = 4, opt_timeout = 90
      WHERE flow_slug = 'definitions_test_flow'
      """)

      add_step_with_retry_options("definitions_test_flow", "prepare",
        max_attempts: 2,
        base_delay: 3,
        timeout: 45,
        start_delay: 8
      )

      add_conditional_step("definitions_test_flow", "publish",
        deps: ["prepare"],
        if: %{"approved" => true},
        if_not: %{"blocked" => true},
        when_unmet: "skip-cascade",
        when_exhausted: "skip",
        max_attempts: 5
      )

      assert {:ok,
              %DefinitionSummary{
                flow_slug: "definitions_test_flow",
                flow_type: "flow",
                opt_max_attempts: 7,
                opt_base_delay: 4,
                opt_timeout: 90,
                step_count: 2
              }} = Definitions.get_flow(TestRepo, "definitions_test_flow")

      assert {:ok, [%Step{step_slug: "prepare"}, %Step{step_slug: "publish"}]} =
               Definitions.list_steps(TestRepo, "definitions_test_flow")

      assert {:ok,
              %Step{
                step_slug: "prepare",
                step_type: "single",
                step_index: 0,
                deps_count: 0,
                opt_max_attempts: 2,
                opt_base_delay: 3,
                opt_timeout: 45,
                opt_start_delay: 8,
                required_input_pattern: nil,
                forbidden_input_pattern: nil,
                when_unmet: "skip",
                when_exhausted: "fail"
              }} = Definitions.get_step(TestRepo, "definitions_test_flow", "prepare")

      assert {:ok,
              %Step{
                step_slug: "publish",
                deps_count: 1,
                required_input_pattern: %{"approved" => true},
                forbidden_input_pattern: %{"blocked" => true},
                when_unmet: "skip-cascade",
                when_exhausted: "skip"
              }} = Definitions.get_step(TestRepo, "definitions_test_flow", "publish")

      assert {:ok,
              [
                %Dep{
                  flow_slug: "definitions_test_flow",
                  step_slug: "publish",
                  dep_slug: "prepare"
                }
              ]} = Definitions.list_deps(TestRepo, "definitions_test_flow")

      assert {:error, :not_found} =
               Definitions.get_step(TestRepo, "definitions_test_flow", "missing")

      assert {:error, :not_found} = Definitions.get_flow(TestRepo, "missing")
    end
  end

  describe "flow and job summaries" do
    test "filters by definition type and calculates only explicit 24-hour statistics" do
      create_flow("definitions_test_recent_flow")
      add_step("definitions_test_recent_flow", "work")
      create_flow("definitions_test_job")
      add_step("definitions_test_job", "perform")

      TestRepo.query!(
        "UPDATE pgflow.flows SET flow_type = 'job' WHERE flow_slug = 'definitions_test_job'"
      )

      completed_id = start_flow_run("definitions_test_recent_flow", %{})
      failed_id = start_flow_run("definitions_test_recent_flow", %{})
      old_id = start_flow_run("definitions_test_recent_flow", %{})

      terminalize_run(completed_id, "completed", 10, 2)
      terminalize_run(failed_id, "failed", 5, 1)
      terminalize_run(old_id, "completed", 30, 25)

      assert {:ok,
              [
                %DefinitionSummary{
                  flow_slug: "definitions_test_recent_flow",
                  flow_type: "flow",
                  total_runs_24h: 2,
                  completed_runs_24h: 1,
                  failed_runs_24h: 1,
                  success_rate_24h: success_rate,
                  avg_duration_ms: avg_duration,
                  p95_duration_ms: p95_duration,
                  step_count: 1
                }
              ]} = Definitions.list_flows(TestRepo)

      assert Decimal.equal?(success_rate, Decimal.new("50.0"))
      assert Decimal.equal?(avg_duration, Decimal.new(10_000))
      assert_in_delta p95_duration, 10_000, 1

      assert {:ok, [%DefinitionSummary{flow_slug: "definitions_test_job", flow_type: "job"}]} =
               Definitions.list_jobs(TestRepo)

      assert {:ok, 1} = Definitions.count_flows(TestRepo)
      assert {:ok, 1} = Definitions.count_jobs(TestRepo)
      assert {:error, :not_found} = Definitions.get_flow(TestRepo, "definitions_test_job")
      assert {:error, :not_found} = Definitions.get_job(TestRepo, "definitions_test_recent_flow")
    end

    test "paginates definitions deterministically before calculating their aggregates" do
      Enum.each(["a", "b", "c"], fn suffix ->
        create_flow("definitions_test_page_#{suffix}")
        add_step("definitions_test_page_#{suffix}", "work")
      end)

      assert {:ok, [first, second]} = Definitions.list_flows(TestRepo, limit: 2)

      assert Enum.map([first, second], & &1.flow_slug) == [
               "definitions_test_page_a",
               "definitions_test_page_b"
             ]

      assert {:ok, [%DefinitionSummary{flow_slug: "definitions_test_page_c"}]} =
               Definitions.list_flows(TestRepo, cursor: second.flow_slug, limit: 2)
    end
  end

  describe "elixir cron backend" do
    setup do
      previous = Backend.get_cached(TestRepo)
      Backend.put_cached(TestRepo, :elixir)

      on_exit(fn ->
        if previous,
          do: Backend.put_cached(TestRepo, previous),
          else: Backend.clear_cached(TestRepo)
      end)
    end

    test "reads the configured timezone, 24h statistics and last run with the cached backend" do
      previous = Calendar.get_time_zone_database()
      Calendar.put_time_zone_database(PgFlow.Test.FixedTimeZoneDatabase)
      on_exit(fn -> Calendar.put_time_zone_database(previous) end)
      slug = "definitions_test_elixir"
      create_flow(slug)
      add_step(slug, "work")
      terminalize_run(start_flow_run(slug, %{}), "completed", 10, 1)
      terminalize_run(start_flow_run(slug, %{}), "failed", 10, 25)

      assert {:ok, :elixir} =
               Definitions.schedule(TestRepo, :definitions_test_elixir, "0 8 * * *",
                 timezone: "America/New_York",
                 input: %{name: "O'Brian"}
               )

      assert %{rows: [[%{"name" => "O'Brian"}, %DateTime{hour: 12}]]} =
               TestRepo.query!(
                 "SELECT input, next_run_at FROM pgflow.cron_schedules WHERE flow_slug = $1",
                 [slug]
               )

      assert {:ok,
              %CronSummary{
                last_run_status: "completed",
                last_run_at: %DateTime{},
                total_runs_24h: 1,
                completed_runs_24h: 1,
                next_run_at: %DateTime{hour: 12}
              }} =
               Definitions.get_cron(TestRepo, slug, backend: :elixir)
    end

    test "paginates SQL schedules before initialization and excludes dangling rows" do
      for slug <- ["alpha", "beta", "gamma"] do
        create_flow(slug)

        TestRepo.query!("SELECT pgflow.schedule_cron($1, '0 9 * * *', '{}', 'UTC', 'elixir')", [
          slug
        ])
      end

      assert {:ok, :elixir} =
               Definitions.schedule(TestRepo, "dangling", "0 8 * * *", backend: :elixir)

      assert {:ok, 3} = Definitions.count_crons(TestRepo, backend: :elixir)

      assert {:ok, [%CronSummary{flow_slug: "beta", next_run_at: %DateTime{hour: 9}}]} =
               Definitions.list_crons(TestRepo, backend: :elixir, cursor: "alpha", limit: 1)

      assert {:error, :not_found} = Definitions.get_cron(TestRepo, "dangling")
      assert :ok = Definitions.unschedule(TestRepo, :dangling)
      assert :ok = Definitions.unschedule(TestRepo, :dangling, backend: :elixir)

      assert %{rows: []} =
               TestRepo.query!("SELECT 1 FROM pgflow.cron_schedules WHERE flow_slug = 'dangling'")

      assert :ok = Definitions.unschedule(TestRepo, "alpha")
      assert {:ok, 2} = Definitions.count_crons(TestRepo)
    end

    test "resuming a paused schedule skips missed slots" do
      slug = "definitions_test_paused"
      create_flow(slug)
      assert {:error, :not_found} = Definitions.set_cron_active(TestRepo, slug, false)
      assert {:ok, :elixir} = Definitions.schedule(TestRepo, slug, "* * * * *", active: false)
      assert {:ok, %CronSummary{is_active: false}} = Definitions.get_cron(TestRepo, slug)
      TestRepo.query!("UPDATE pgflow.cron_schedules SET next_run_at = now() - interval '1 hour'")
      assert :ok = Definitions.set_cron_active(TestRepo, slug, true, backend: :elixir)

      assert %{rows: [[true, true]]} =
               TestRepo.query!(
                 "SELECT active, next_run_at > now() FROM pgflow.cron_schedules WHERE flow_slug = $1",
                 [slug]
               )

      assert :ok = Definitions.set_cron_active(TestRepo, slug, false)
      assert {:ok, %CronSummary{is_active: false}} = Definitions.get_cron(TestRepo, slug)
    end

    test "scheduling a paused flow again skips missed slots but keeps an active overdue slot" do
      slug = "definitions_test_reschedule"
      create_flow(slug)
      assert {:ok, :elixir} = Definitions.schedule(TestRepo, slug, "0 * * * *")
      overdue = "UPDATE pgflow.cron_schedules SET next_run_at = now() - interval '1 hour'"
      future? = "SELECT active, next_run_at > now() FROM pgflow.cron_schedules"

      # A redeploy must not lose the run that is due.
      TestRepo.query!(overdue)
      assert {:ok, :elixir} = Definitions.schedule(TestRepo, slug, "0 * * * *")
      assert %{rows: [[true, false]]} = TestRepo.query!(future?)

      assert {:ok, %CronSummary{next_run_at: next}} = Definitions.get_cron(TestRepo, slug)
      assert DateTime.before?(next, DateTime.utc_now())

      assert :ok = Definitions.set_cron_active(TestRepo, slug, false)

      TestRepo.query!("SELECT pgflow.schedule_cron($1, '0 * * * *', '{}', 'UTC', 'elixir')", [
        slug
      ])

      assert %{rows: [[false, nil]]} = TestRepo.query!(future?)

      assert {:ok, :elixir} = Definitions.schedule(TestRepo, slug, "0 * * * *")
      assert %{rows: [[true, true]]} = TestRepo.query!(future?)
    end

    test "pauses a schedule that cannot be evaluated" do
      TestRepo.query!("SELECT pgflow.schedule_cron('broken', '@reboot', '{}', 'UTC', 'elixir')")
      assert :ok = Definitions.set_cron_active(TestRepo, "broken", false)

      assert {:error, :invalid_cron_expression} =
               Definitions.set_cron_active(TestRepo, "broken", true)
    end

    test "unschedules from both backends unless one is named" do
      slug = "definitions_test_both"

      schedule_both = fn ->
        for backend <- [:elixir, :pg_cron],
            do:
              assert(
                {:ok, _} = Definitions.schedule(TestRepo, slug, "0 * * * *", backend: backend)
              )
      end

      jobs = fn ->
        TestRepo.query!("SELECT 1 FROM cron.job WHERE jobname = $1", ["pgflow:" <> slug]).num_rows
      end

      schedule_both.()
      assert :ok = Definitions.unschedule(TestRepo, slug, backend: :elixir)
      assert jobs.() == 1

      schedule_both.()
      assert :ok = Definitions.unschedule(TestRepo, slug)
      assert jobs.() == 0
      assert %{rows: []} = TestRepo.query!("SELECT 1 FROM pgflow.cron_schedules")
    end

    test "defaults the timezone to the config of the same repo" do
      previous_database = Calendar.get_time_zone_database()
      previous_config = :persistent_term.get({PgFlow, :config}, nil)
      Calendar.put_time_zone_database(PgFlow.Test.FixedTimeZoneDatabase)

      on_exit(fn ->
        Calendar.put_time_zone_database(previous_database)

        if previous_config,
          do: :persistent_term.put({PgFlow, :config}, previous_config),
          else: :persistent_term.erase({PgFlow, :config})
      end)

      for {repo, timezone} <- [{TestRepo, "America/New_York"}, {SomeOtherRepo, "Etc/UTC"}] do
        :persistent_term.put({PgFlow, :config}, repo: repo, cron_timezone: "America/New_York")
        assert {:ok, :elixir} = Definitions.schedule(TestRepo, "zoned", "0 8 * * *")

        assert %{rows: [[^timezone]]} =
                 TestRepo.query!("SELECT timezone FROM pgflow.cron_schedules")
      end
    end

    test "rejects invalid parameters before writing" do
      assert {:error, :invalid_flow_slug} = Definitions.schedule(TestRepo, "a-b", "* * * * *")
      assert {:error, :invalid_cron_expression} = Definitions.schedule(TestRepo, :alpha, "bogus")

      assert {:error, :invalid_input} =
               Definitions.schedule(TestRepo, :alpha, "* * * * *", input: [])

      assert {:error, :invalid_timezone} =
               Definitions.schedule(TestRepo, :alpha, "* * * * *", timezone: "")

      assert {:error, :utc_only_time_zone_database} =
               Definitions.schedule(TestRepo, :alpha, "* * * * *", timezone: "America/New_York")

      assert {:error, :invalid_active} =
               Definitions.schedule(TestRepo, :alpha, "* * * * *", active: 1)

      assert %{rows: []} = TestRepo.query!("SELECT 1 FROM pgflow.cron_schedules")
    end

    test "disabled backend exposes no entries and rejects writes" do
      create_flow("alpha")
      assert {:ok, :elixir} = Definitions.schedule(TestRepo, "alpha", "* * * * *")
      opts = [backend: :disabled]
      assert {:ok, []} = Definitions.list_crons(TestRepo, opts)
      assert {:ok, 0} = Definitions.count_crons(TestRepo, opts)
      assert {:error, :not_found} = Definitions.get_cron(TestRepo, "alpha", opts)
      assert {:error, :cron_disabled} = Definitions.schedule(TestRepo, :alpha, "* * * * *", opts)
      assert {:error, :cron_disabled} = Definitions.unschedule(TestRepo, :alpha, opts)
      assert {:error, :cron_disabled} = Definitions.set_cron_active(TestRepo, :alpha, false, opts)
    end
  end

  describe "cron summaries" do
    test "registers and toggles an owner-scoped pg_cron schedule" do
      slug = "definitions_test_pg_cron"
      create_flow(slug)
      assert {:ok, :pg_cron} = Definitions.schedule(TestRepo, slug, "0 * * * *", active: false)
      assert {:ok, %CronSummary{is_active: false}} = Definitions.get_cron(TestRepo, slug)
      assert :ok = Definitions.set_cron_active(TestRepo, slug, true)
      assert {:ok, %CronSummary{is_active: true}} = Definitions.get_cron(TestRepo, slug)
      assert :ok = Definitions.unschedule(TestRepo, slug)
      assert {:error, :not_found} = Definitions.set_cron_active(TestRepo, slug, true)
    end

    setup do
      previous_database = Calendar.get_time_zone_database()
      Calendar.put_time_zone_database(PgFlow.Test.FixedTimeZoneDatabase)
      on_exit(fn -> Calendar.put_time_zone_database(previous_database) end)

      TestRepo.query!("""
      SELECT cron.unschedule(jobname)
      FROM cron.job
      WHERE jobname LIKE 'pgflow:definitions_test_%'
      """)

      on_exit(fn ->
        Sandbox.mode(TestRepo, :auto)

        try do
          TestRepo.query!("DELETE FROM cron.job WHERE jobname LIKE 'pgflow:definitions_test_%'")
        after
          Sandbox.mode(TestRepo, :manual)
        end
      end)

      :ok
    end

    test "joins stored schedules and returns typed last and next run data" do
      create_flow("definitions_test_cron")
      add_step("definitions_test_cron", "work")
      schedule_cron("definitions_test_cron", "*/15 * * * *", active: false)

      run_id = start_flow_run("definitions_test_cron", %{})
      terminalize_run(run_id, "completed", 12, 1)

      assert {:ok,
              %CronSummary{
                flow_slug: "definitions_test_cron",
                flow_type: "flow",
                cron_expression: "*/15 * * * *",
                is_active: false,
                total_runs_24h: 1,
                completed_runs_24h: 1,
                failed_runs_24h: 0,
                last_run_status: "completed",
                last_run_at: %DateTime{},
                next_run_at: %DateTime{}
              }} = Definitions.get_cron(TestRepo, "definitions_test_cron")

      assert {:ok, [%CronSummary{flow_slug: "definitions_test_cron"}]} =
               Definitions.list_crons(TestRepo, limit: 1)

      assert {:ok, 1} = Definitions.count_crons(TestRepo)
      assert {:error, :not_found} = Definitions.get_cron(TestRepo, "missing")
    end

    test "uses cron.timezone for the next run and safely ignores unsupported schedules" do
      create_flow("definitions_test_timezone")
      create_flow("definitions_test_reboot")
      create_flow("definitions_test_invalid")
      schedule_cron("definitions_test_timezone", "0 8 * * *")
      schedule_cron("definitions_test_reboot", "@reboot")
      schedule_cron("definitions_test_invalid", "0 * * * *")

      TestRepo.query!(
        "UPDATE cron.job SET schedule = 'not-a-cron' WHERE jobname = 'pgflow:definitions_test_invalid'"
      )

      assert {:ok, %CronSummary{next_run_at: %DateTime{} = next_run_at}} =
               Definitions.get_cron(TestRepo, "definitions_test_timezone")

      assert next_run_at.time_zone == "Etc/UTC"

      %{rows: [[server_time_zone]]} =
        TestRepo.query!("SELECT current_setting('cron.timezone')")

      local_time_zone =
        if server_time_zone in ["GMT", "UTC"], do: "Etc/UTC", else: server_time_zone

      assert {:ok, local_next_run} =
               DateTime.shift_zone(
                 next_run_at,
                 local_time_zone,
                 PgFlow.Test.FixedTimeZoneDatabase
               )

      assert local_next_run.hour == 8

      assert {:ok, %CronSummary{next_run_at: nil}} =
               Definitions.get_cron(TestRepo, "definitions_test_reboot")

      assert {:ok, %CronSummary{next_run_at: nil}} =
               Definitions.get_cron(TestRepo, "definitions_test_invalid")

      Calendar.put_time_zone_database(Calendar.UTCOnlyTimeZoneDatabase)

      # A UTC-only database can resolve only a UTC server zone.
      assert {:ok, %CronSummary{next_run_at: unresolved_next_run}} =
               Definitions.get_cron(TestRepo, "definitions_test_timezone")

      if local_time_zone == "Etc/UTC",
        do: assert(%DateTime{} = unresolved_next_run),
        else: assert(is_nil(unresolved_next_run))

      Calendar.put_time_zone_database(PgFlow.Test.FixedTimeZoneDatabase)
    end

    test "keeps exact lookup and cursor pagination isolated from neighboring cron rows" do
      Enum.each(Enum.with_index(["a", "b", "c"]), fn {suffix, minute} ->
        flow_slug = "definitions_test_cron_#{suffix}"
        create_flow(flow_slug)
        schedule_cron(flow_slug, "#{minute} * * * *")
      end)

      assert {:ok, %CronSummary{flow_slug: "definitions_test_cron_b"}} =
               Definitions.get_cron(TestRepo, "definitions_test_cron_b")

      assert {:ok, [first, second]} = Definitions.list_crons(TestRepo, limit: 2)

      assert Enum.map([first, second], & &1.flow_slug) == [
               "definitions_test_cron_a",
               "definitions_test_cron_b"
             ]

      assert {:ok, [%CronSummary{flow_slug: "definitions_test_cron_c"}]} =
               Definitions.list_crons(TestRepo, cursor: second.flow_slug, limit: 2)
    end

    test "preserves completion-time semantics for the most recent cron run" do
      Enum.each(["completed", "failed", "started"], fn status ->
        flow_slug = "definitions_test_#{status}_cron"
        create_flow(flow_slug)
        add_step(flow_slug, "work")
        schedule_cron(flow_slug, "0 * * * *")
      end)

      completed_run_id = start_flow_run("definitions_test_completed_cron", %{})
      failed_run_id = start_flow_run("definitions_test_failed_cron", %{})
      started_run_id = start_flow_run("definitions_test_started_cron", %{})

      terminalize_run(completed_run_id, "completed", 10, 3)
      terminalize_run(failed_run_id, "failed", 10, 2)
      set_run_started_at(started_run_id, 1)

      assert {:ok, %CronSummary{last_run_at: %DateTime{}, last_run_status: "completed"}} =
               Definitions.get_cron(TestRepo, "definitions_test_completed_cron")

      Enum.each(["failed", "started"], fn status ->
        assert {:ok, %CronSummary{last_run_at: nil, last_run_status: ^status}} =
                 Definitions.get_cron(TestRepo, "definitions_test_#{status}_cron")
      end)
    end
  end

  describe "unschedule/2" do
    test "unschedules present definitions and is idempotent when the schedule is absent" do
      create_flow("definitions_test_unschedule")
      schedule_cron("definitions_test_unschedule", "0 * * * *")

      assert :ok = Definitions.unschedule(TestRepo, "definitions_test_unschedule")
      assert {:error, :not_found} = Definitions.get_cron(TestRepo, "definitions_test_unschedule")
      assert :ok = Definitions.unschedule(TestRepo, "definitions_test_unschedule")
    end

    test "unschedules a dangling PgFlow schedule without requiring a stored definition" do
      schedule_cron("definitions_test_dangling", "0 * * * *")

      assert :ok = Definitions.unschedule(TestRepo, "definitions_test_dangling")

      assert %{rows: [[0]]} =
               TestRepo.query!("SELECT count(*) FROM cron.job WHERE jobname = $1", [
                 "pgflow:definitions_test_dangling"
               ])
    end

    test "reports another role's surviving same-named job to a superuser as :not_owned" do
      role = "definitions_test_cron_owner_#{System.unique_integer([:positive])}"
      job_name = "pgflow:definitions_test_owned_schedule"

      TestRepo.query!("CREATE ROLE #{role}")
      TestRepo.query!("GRANT USAGE ON SCHEMA cron TO #{role}")

      try do
        TestRepo.transaction(fn ->
          TestRepo.query!("SET LOCAL ROLE #{role}")
          TestRepo.query!("SELECT cron.schedule($1, $2, 'SELECT 1')", [job_name, "0 * * * *"])
          TestRepo.query!("RESET ROLE")
          schedule_cron("definitions_test_owned_schedule", "0 * * * *")

          assert {:error, :not_owned} =
                   Definitions.unschedule(TestRepo, "definitions_test_owned_schedule")

          assert %{rows: [[^role]]} =
                   TestRepo.query!("SELECT username FROM cron.job WHERE jobname = $1", [job_name])

          TestRepo.query!("SET LOCAL ROLE #{role}")
          TestRepo.query!("SELECT cron.unschedule($1::text)", [job_name])
          TestRepo.query!("RESET ROLE")
        end)
      after
        TestRepo.query!("REVOKE USAGE ON SCHEMA cron FROM #{role}")
        TestRepo.query!("DROP ROLE #{role}")
      end

      assert %{rows: [[0]]} =
               TestRepo.query!("SELECT count(*) FROM cron.job WHERE jobname = $1", [job_name])

      assert %{rows: [[false]]} =
               TestRepo.query!("SELECT EXISTS(SELECT 1 FROM pg_roles WHERE rolname = $1)", [role])
    end

    test "rejects invalid slugs and returns tagged database errors" do
      assert {:error, :invalid_flow_slug} = Definitions.unschedule(TestRepo, "invalid-slug")
      assert {:error, :invalid_flow_slug} = Definitions.unschedule(TestRepo, 123)

      TestRepo.query!("ALTER TABLE cron.job RENAME TO job_unavailable")

      try do
        assert {:error, %Postgrex.Error{}} =
                 Definitions.unschedule(TestRepo, "definitions_test_database_error")
      after
        TestRepo.query!("ALTER TABLE cron.job_unavailable RENAME TO job")
      end
    end
  end

  defp schedule_cron(flow_slug, schedule, opts \\ []) do
    job_name = "pgflow:#{flow_slug}"

    TestRepo.query!("SELECT cron.schedule($1, $2, 'SELECT 1')", [job_name, schedule])
    set_cron_active(job_name, Keyword.get(opts, :active, true))
  end

  defp set_cron_active(_job_name, true), do: :ok

  defp set_cron_active(job_name, false) do
    TestRepo.query!("UPDATE cron.job SET active = false WHERE jobname = $1", [job_name])
    :ok
  end

  defp set_run_started_at(run_id, hours_ago) do
    TestRepo.query!(
      "UPDATE pgflow.runs SET started_at = now() - ($2 * interval '1 hour') WHERE run_id = $1",
      [Ecto.UUID.dump!(run_id), hours_ago]
    )
  end

  defp terminalize_run(run_id, "completed", duration_seconds, hours_ago) do
    TestRepo.query!(
      """
      UPDATE pgflow.runs
      SET status = 'completed', remaining_steps = 0, failed_at = NULL,
          started_at = now() - ($3 * interval '1 hour'),
          completed_at = now() - ($3 * interval '1 hour') + ($2 * interval '1 second')
      WHERE run_id = $1
      """,
      [Ecto.UUID.dump!(run_id), duration_seconds, hours_ago]
    )
  end

  defp terminalize_run(run_id, "failed", duration_seconds, hours_ago) do
    TestRepo.query!(
      """
      UPDATE pgflow.runs
      SET status = 'failed', remaining_steps = 0, completed_at = NULL,
          started_at = now() - ($3 * interval '1 hour'),
          failed_at = now() - ($3 * interval '1 hour') + ($2 * interval '1 second')
      WHERE run_id = $1
      """,
      [Ecto.UUID.dump!(run_id), duration_seconds, hours_ago]
    )
  end
end
