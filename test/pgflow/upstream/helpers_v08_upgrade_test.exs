defmodule PgFlow.Upstream.HelpersV08UpgradeTest do
  use ExUnit.Case, async: false

  import PgFlow.Test.UpstreamUpgrade

  alias Ecto.Adapters.SQL.Sandbox
  alias PgFlow.Cron.{Backend, Scheduler}
  alias PgFlow.{Definitions, FlowCompiler, TestRepo}

  @moduletag :integration
  @moduletag :migration

  test "upgrades from V07 to V08 and rolls back cleanly without affecting existing data" do
    fixture = fixture!()

    in_fixture(fixture, fn ->
      migrate!([:core_v03, :helpers_v07])

      flow_count = scalar!("SELECT count(*) FROM pgflow.flows")
      run_count = scalar!("SELECT count(*) FROM pgflow.runs")

      migrate!(:helpers_v08)

      assert helpers_version() == 8
      assert scalar!("SELECT count(*) FROM pgflow.flows") == flow_count
      assert scalar!("SELECT count(*) FROM pgflow.runs") == run_count
      assert scalar!("SELECT to_regclass('pgflow.cron_schedules') IS NOT NULL")
      assert scalar!("SELECT to_regclass('pgflow.idx_cron_schedules_due') IS NOT NULL")
      assert scalar!("SELECT pgflow.pg_cron_available()") == false

      assert scalar!("""
             SELECT count(*)
             FROM pg_constraint
             WHERE conrelid = 'pgflow.cron_schedules'::regclass
               AND contype = 'f'
             """) == 0

      assert function_arguments("pg_cron_available") == [""]

      assert function_arguments("schedule_cron") == [
               "p_flow_slug text, p_cron_expression text, p_input jsonb, " <>
                 "p_timezone text, p_backend text"
             ]

      assert function_arguments("unschedule_cron") == ["p_flow_slug text, p_backend text"]

      Ecto.Migrator.down(
        TestRepo,
        9_000_000_208,
        PgFlow.Upstream.HelpersV08Migration,
        log: false
      )

      assert helpers_version() == 7
      assert scalar!("SELECT to_regclass('pgflow.cron_schedules') IS NULL")
      assert function_arguments("pg_cron_available") == []
      assert function_arguments("schedule_cron") == []
      assert function_arguments("unschedule_cron") == []
      assert scalar!("SELECT count(*) FROM pgflow.flows") == flow_count
      assert scalar!("SELECT count(*) FROM pgflow.runs") == run_count

      migrate!(:helpers_v08)
      assert helpers_version() == 8
    end)
  end

  test "portable migration and runtime APIs run a flow without pg_cron" do
    fixture = fixture!()
    cached = Backend.get_cached(TestRepo)

    on_exit(fn ->
      if cached, do: Backend.put_cached(TestRepo, cached), else: Backend.clear_cached(TestRepo)
    end)

    Backend.put_cached(TestRepo, :pg_cron)

    in_fixture(fixture, fn ->
      migrate!([:core_v03, :helpers_v07, :helpers_v08])
      assert {:ok, :elixir} = Backend.resolve(TestRepo)
      TestRepo.query!("SELECT 1 FROM pgflow.create_flow('portable_cron')")
      TestRepo.query!("SELECT 1 FROM pgflow.add_step('portable_cron', 'work')")
      payload = %{"note" => "it's $$safe$$"}
      TestRepo.query!(FlowCompiler.cron_schedule_sql(:portable_cron, "0 * * * *", payload))
      assert {:ok, %{initialized: 1}} = Scheduler.run_due(TestRepo, now: ~U[2026-12-15 10:00:00Z])
      assert {:ok, %{triggered: 1}} = Scheduler.run_due(TestRepo, now: ~U[2026-12-15 11:00:00Z])
      assert scalar!("SELECT input FROM pgflow.runs WHERE flow_slug = 'portable_cron'") == payload
      assert {:ok, %{total_runs_24h: 1}} = Definitions.get_cron(TestRepo, "portable_cron")
      assert :ok = Definitions.unschedule(TestRepo, "portable_cron")
      assert {:ok, 0} = Definitions.count_crons(TestRepo)
    end)
  end

  test "schedules, updates, and unschedules elixir cron rows with next_run_at preservation" do
    fixture = fixture!()

    in_fixture(fixture, fn ->
      migrate!([:core_v03, :helpers_v07, :helpers_v08])

      assert scalar!(
               "SELECT pgflow.schedule_cron($1, $2, $3::jsonb, $4, $5)",
               ["v08_test", "0 * * * *", %{"a" => 1}, "Etc/UTC", "elixir"]
             ) == "elixir"

      assert [
               ["0 * * * *", %{"a" => 1}, "Etc/UTC", true, nil, nil, nil]
             ] =
               TestRepo.query!(
                 """
                 SELECT cron_expression, input, timezone, active,
                        next_run_at, last_run_at, last_run_id
                 FROM pgflow.cron_schedules
                 WHERE flow_slug = 'v08_test'
                 """,
                 []
               ).rows

      next_run = ~U[2026-12-15 13:00:00.000000Z]

      TestRepo.query!(
        """
        UPDATE pgflow.cron_schedules
        SET next_run_at = $1, active = false
        WHERE flow_slug = 'v08_test'
        """,
        [next_run]
      )

      # Re-scheduling with same expression and timezone preserves next_run_at and the pause.
      assert scalar!(
               "SELECT pgflow.schedule_cron($1, $2, $3::jsonb, $4, $5)",
               ["v08_test", "0 * * * *", %{"a" => 2}, "Etc/UTC", "elixir"]
             ) == "elixir"

      assert [[%{"a" => 2}, false, ^next_run]] =
               TestRepo.query!(
                 """
                 SELECT input, active, next_run_at
                 FROM pgflow.cron_schedules
                 WHERE flow_slug = 'v08_test'
                 """,
                 []
               ).rows

      # Changing expression resets next_run_at to NULL.
      assert scalar!(
               "SELECT pgflow.schedule_cron($1, $2, $3::jsonb, $4, $5)",
               ["v08_test", "*/15 * * * *", %{"a" => 2}, "Etc/UTC", "elixir"]
             ) == "elixir"

      assert is_nil(
               scalar!(
                 "SELECT next_run_at FROM pgflow.cron_schedules WHERE flow_slug = 'v08_test'"
               )
             )

      # Changing timezone resets next_run_at to NULL.
      TestRepo.query!(
        "UPDATE pgflow.cron_schedules SET next_run_at = $1 WHERE flow_slug = 'v08_test'",
        [next_run]
      )

      assert scalar!(
               "SELECT pgflow.schedule_cron($1, $2, $3::jsonb, $4, $5)",
               ["v08_test", "*/15 * * * *", %{"a" => 2}, "America/New_York", "elixir"]
             ) == "elixir"

      assert [["America/New_York", nil]] =
               TestRepo.query!(
                 """
                 SELECT timezone, next_run_at
                 FROM pgflow.cron_schedules
                 WHERE flow_slug = 'v08_test'
                 """,
                 []
               ).rows

      # Auto backend falls back to elixir when pg_cron is unavailable.
      assert scalar!(
               "SELECT pgflow.schedule_cron($1, $2, $3::jsonb, $4, $5)",
               ["v08_auto", "0 * * * *", %{}, "Etc/UTC", "auto"]
             ) == "elixir"

      TestRepo.query!("SELECT pgflow.unschedule_cron('v08_test', 'elixir')")

      assert scalar!("SELECT count(*) FROM pgflow.cron_schedules WHERE flow_slug = 'v08_test'") ==
               0

      assert scalar!("SELECT count(*) FROM pgflow.cron_schedules WHERE flow_slug = 'v08_auto'") ==
               1

      TestRepo.query!("SELECT pgflow.unschedule_cron('v08_auto', 'auto')")

      assert scalar!("SELECT count(*) FROM pgflow.cron_schedules") == 0
    end)
  end

  test "rejects invalid slugs, unknown backends, and blank cron expressions" do
    fixture = fixture!()

    in_fixture(fixture, fn ->
      migrate!([:core_v03, :helpers_v07, :helpers_v08])

      assert_raise Postgrex.Error, ~r/Invalid flow slug/, fn ->
        TestRepo.query!(
          "SELECT pgflow.schedule_cron($1, $2, $3::jsonb, $4, $5)",
          ["invalid-slug", "0 * * * *", %{}, "Etc/UTC", "elixir"]
        )
      end

      assert_raise Postgrex.Error, ~r/Invalid cron backend/, fn ->
        TestRepo.query!(
          "SELECT pgflow.schedule_cron($1, $2, $3::jsonb, $4, $5)",
          ["valid_slug", "0 * * * *", %{}, "Etc/UTC", "oban"]
        )
      end

      assert_raise Postgrex.Error, ~r/Cron expression must not be empty/, fn ->
        TestRepo.query!(
          "SELECT pgflow.schedule_cron($1, $2, $3::jsonb, $4, $5)",
          ["valid_slug", "   ", %{}, "Etc/UTC", "elixir"]
        )
      end

      assert_raise Postgrex.Error, ~r/Invalid flow slug/, fn ->
        TestRepo.query!("SELECT pgflow.unschedule_cron('invalid-slug', 'elixir')")
      end

      assert_raise Postgrex.Error, ~r/Invalid cron backend/, fn ->
        TestRepo.query!("SELECT pgflow.unschedule_cron('valid_slug', 'oban')")
      end

      # Rows written without the helper cannot hold values that would break a sweep.
      for values <- [
            "'bad slug!', '0 * * * *', '{}', NULL",
            "'valid_slug', ' ', '{}', NULL",
            "'valid_slug', '0 * * * *', 'null', NULL",
            "'valid_slug', '0 * * * *', '{}', 'infinity'"
          ] do
        assert_raise Postgrex.Error, ~r/check_violation/, fn ->
          TestRepo.query!(
            "INSERT INTO pgflow.cron_schedules (flow_slug, cron_expression, input, next_run_at) " <>
              "VALUES (#{values})"
          )
        end
      end
    end)
  end

  test "supports pg_cron availability, special JSON scheduling, and owner-scoped unscheduling" do
    :ok = Sandbox.checkout(TestRepo)
    on_exit(fn -> Sandbox.mode(TestRepo, :manual) end)

    assert scalar!("SELECT pgflow.pg_cron_available()") == true

    # A role without USAGE on schema cron sees pg_cron_available() = false.
    restricted_role = "v08_no_cron_#{System.unique_integer([:positive])}"
    TestRepo.query!("CREATE ROLE #{restricted_role}")
    TestRepo.query!("GRANT USAGE ON SCHEMA pgflow TO #{restricted_role}")
    TestRepo.query!("SET LOCAL ROLE #{restricted_role}")
    assert scalar!("SELECT pgflow.pg_cron_available()") == false
    TestRepo.query!("RESET ROLE")

    # Schedule via pg_cron with input containing $$ and single quotes.
    payload = %{"k" => "v", "quote" => "it's $$safe$$"}

    assert scalar!(
             "SELECT pgflow.schedule_cron($1, $2, $3::jsonb, $4, $5)",
             ["v08_pg", "0 * * * *", payload, "Etc/UTC", "pg_cron"]
           ) == "pg_cron"

    assert [["0 * * * *", command, true]] =
             TestRepo.query!(
               "SELECT schedule, command, active FROM cron.job WHERE jobname = 'pgflow:v08_pg'"
             ).rows

    assert command =~ "SELECT pgflow.start_flow('v08_pg',"
    assert command =~ "it''s $$safe$$"

    # Prove the generated pg_cron command executes cleanly and preserves input JSON.
    TestRepo.query!("SELECT pgflow.create_flow('v08_pg')")
    TestRepo.query!("SELECT pgflow.add_step('v08_pg', 'work')")
    assert %{num_rows: 1} = TestRepo.query!(command)
    assert scalar!("SELECT input FROM pgflow.runs WHERE flow_slug = 'v08_pg'") == payload

    # Auto resolves to pg_cron on pgflow_test.
    assert scalar!(
             "SELECT pgflow.schedule_cron($1, $2, $3::jsonb, $4, $5)",
             ["v08_auto_pg", "5 * * * *", %{}, "Etc/UTC", "auto"]
           ) == "pg_cron"

    assert scalar!("SELECT count(*) FROM cron.job WHERE jobname = 'pgflow:v08_auto_pg'") == 1

    # Unschedule pg_cron removes our job.
    TestRepo.query!("SELECT pgflow.unschedule_cron('v08_pg', 'pg_cron')")
    assert scalar!("SELECT count(*) FROM cron.job WHERE jobname = 'pgflow:v08_pg'") == 0

    # Owner-scoped pg_cron unschedule leaves another role's job intact.
    other_role = "v08_cron_owner_#{System.unique_integer([:positive])}"
    TestRepo.query!("CREATE ROLE #{other_role}")
    TestRepo.query!("GRANT USAGE ON SCHEMA cron TO #{other_role}")
    TestRepo.query!("SET LOCAL ROLE #{other_role}")
    TestRepo.query!("SELECT cron.schedule('pgflow:v08_owned', '0 * * * *', 'SELECT 1')")
    TestRepo.query!("RESET ROLE")

    TestRepo.query!("SELECT pgflow.unschedule_cron('v08_owned', 'pg_cron')")

    assert scalar!("SELECT username FROM cron.job WHERE jobname = 'pgflow:v08_owned'") ==
             other_role

    # Auto unschedule cleans both cron_schedules and cron.job.
    assert scalar!(
             "SELECT pgflow.schedule_cron($1, $2, $3::jsonb, $4, $5)",
             ["v08_both", "0 * * * *", %{}, "Etc/UTC", "elixir"]
           ) == "elixir"

    assert scalar!(
             "SELECT pgflow.schedule_cron($1, $2, $3::jsonb, $4, $5)",
             ["v08_both", "0 * * * *", %{}, "Etc/UTC", "pg_cron"]
           ) == "pg_cron"

    assert scalar!("SELECT count(*) FROM pgflow.cron_schedules WHERE flow_slug = 'v08_both'") == 1
    assert scalar!("SELECT count(*) FROM cron.job WHERE jobname = 'pgflow:v08_both'") == 1

    TestRepo.query!("SELECT pgflow.unschedule_cron('v08_both', 'auto')")

    assert scalar!("SELECT count(*) FROM pgflow.cron_schedules WHERE flow_slug = 'v08_both'") == 0
    assert scalar!("SELECT count(*) FROM cron.job WHERE jobname = 'pgflow:v08_both'") == 0
  end
end
