defmodule PgFlow.Cron.BackendTest do
  use PgFlow.IntegrationCase

  @moduletag :integration

  alias Ecto.Adapters.SQL.Sandbox
  alias PgFlow.Cron.Backend

  setup do
    previous_cached = Backend.get_cached(TestRepo)
    Backend.clear_cached(TestRepo)

    TestRepo.query!("""
    DELETE FROM cron.job
    WHERE jobname LIKE 'pgflow:backend_test_%' OR jobname = 'backend_test_non_pgflow'
    """)

    on_exit(fn ->
      case previous_cached do
        nil -> Backend.clear_cached(TestRepo)
        value -> Backend.put_cached(TestRepo, value)
      end

      Sandbox.mode(TestRepo, :auto)

      try do
        TestRepo.query!("""
        DELETE FROM cron.job
        WHERE jobname LIKE 'pgflow:backend_test_%' OR jobname = 'backend_test_non_pgflow'
        """)
      after
        Sandbox.mode(TestRepo, :manual)
      end
    end)

    :ok
  end

  describe "probe/1" do
    test "returns {:ok, :pg_cron} when pg_cron is configured and usable" do
      assert {:ok, :pg_cron} = Backend.probe(TestRepo)
    end

    test "falls back to inline availability SQL when pgflow.pg_cron_available/0 is absent" do
      assert {:error, :done} =
               TestRepo.transaction(fn ->
                 TestRepo.query!("DROP FUNCTION IF EXISTS pgflow.pg_cron_available()")
                 assert {:ok, :pg_cron} = Backend.probe(TestRepo)
                 TestRepo.rollback(:done)
               end)

      assert {:ok, :pg_cron} = Backend.probe(TestRepo)
    end

    test "returns {:ok, :elixir} when USAGE on schema cron is unavailable to the role" do
      role = "backend_test_no_cron_#{System.unique_integer([:positive])}"

      TestRepo.query!("CREATE ROLE #{role}")
      TestRepo.query!("GRANT USAGE ON SCHEMA pgflow TO #{role}")
      TestRepo.query!("REVOKE USAGE ON SCHEMA cron FROM #{role}")

      try do
        TestRepo.transaction(fn ->
          TestRepo.query!("SET LOCAL ROLE #{role}")

          assert {:ok, :elixir} = Backend.probe(TestRepo)
          assert {:ok, :elixir} = Backend.resolve(TestRepo, :auto)
          assert {:ok, false} = Backend.pg_cron_jobs_present?(TestRepo)
          assert {:ok, []} = Backend.both_backends_active_slugs(TestRepo)

          TestRepo.query!("RESET ROLE")
        end)
      after
        TestRepo.query!("REVOKE USAGE ON SCHEMA pgflow FROM #{role}")
        TestRepo.query!("DROP ROLE #{role}")
      end
    end
  end

  test "detects pg_cron for an ordinary role that can use it but not read its settings" do
    role = "backend_test_cron_user_#{System.unique_integer([:positive])}"

    assert {:error, :done} =
             TestRepo.transaction(fn ->
               TestRepo.query!("CREATE ROLE #{role}")
               TestRepo.query!("GRANT USAGE ON SCHEMA pgflow, cron TO #{role}")
               TestRepo.query!("GRANT SELECT ON ALL TABLES IN SCHEMA pgflow TO #{role}")
               TestRepo.query!("SET LOCAL ROLE #{role}")

               assert {:ok, :pg_cron} = Backend.probe(TestRepo)
               assert {:ok, []} = PgFlow.Definitions.list_crons(TestRepo)

               assert {:ok, :pg_cron} =
                        PgFlow.Definitions.schedule(TestRepo, "backend_test_role", "0 * * * *")

               TestRepo.query!("RESET ROLE")
               TestRepo.query!("DROP FUNCTION pgflow.pg_cron_available()")
               TestRepo.query!("SET LOCAL ROLE #{role}")
               assert {:ok, :pg_cron} = Backend.probe(TestRepo)
               TestRepo.rollback(:done)
             end)
  end

  describe "resolve/2 and cache helpers" do
    test "returns explicit backend choices without probing or mutating the cache" do
      assert {:ok, :pg_cron} = Backend.resolve(TestRepo, :pg_cron)
      assert {:ok, :elixir} = Backend.resolve(TestRepo, :elixir)
      assert {:ok, :disabled} = Backend.resolve(TestRepo, :disabled)
      assert is_nil(Backend.get_cached(TestRepo))
    end

    test "caches, reads, and clears the resolved backend in persistent_term" do
      assert is_nil(Backend.get_cached(TestRepo))

      assert :ok = Backend.put_cached(TestRepo, :elixir)
      assert Backend.get_cached(TestRepo) == :elixir
      assert {:ok, :elixir} = Backend.resolve(TestRepo, :auto)

      assert :ok = Backend.put_cached(TestRepo, :disabled)
      assert {:ok, :disabled} = Backend.resolve(TestRepo)

      assert :ok = Backend.clear_cached(TestRepo)
      assert is_nil(Backend.get_cached(TestRepo))
      assert {:ok, :pg_cron} = Backend.resolve(TestRepo, :auto)
    end
  end

  describe "pg_cron_jobs_present?/1" do
    test "detects active pgflow:* jobs and ignores inactive or non-pgflow jobs" do
      assert {:ok, false} = Backend.pg_cron_jobs_present?(TestRepo)

      schedule_pg_cron("pgflow:backend_test_inactive", active: false)
      schedule_pg_cron("backend_test_non_pgflow", active: true)
      assert {:ok, false} = Backend.pg_cron_jobs_present?(TestRepo)

      schedule_pg_cron("pgflow:backend_test_active", active: true)
      assert {:ok, true} = Backend.pg_cron_jobs_present?(TestRepo)
    end
  end

  describe "both_backends_active_slugs/1" do
    test "returns sorted slugs active in both pgflow.cron_schedules and cron.job" do
      insert_elixir_schedule("backend_test_zeta", active: true)
      schedule_pg_cron("pgflow:backend_test_zeta", active: true)

      insert_elixir_schedule("backend_test_alpha", active: true)
      schedule_pg_cron("pgflow:backend_test_alpha", active: true)

      insert_elixir_schedule("backend_test_only_elixir", active: true)
      schedule_pg_cron("pgflow:backend_test_only_pg_cron", active: true)

      insert_elixir_schedule("backend_test_inactive_elixir", active: false)
      schedule_pg_cron("pgflow:backend_test_inactive_elixir", active: true)

      insert_elixir_schedule("backend_test_inactive_pg_cron", active: true)
      schedule_pg_cron("pgflow:backend_test_inactive_pg_cron", active: false)

      assert {:ok, ["backend_test_alpha", "backend_test_zeta"]} =
               Backend.both_backends_active_slugs(TestRepo)
    end

    test "returns {:ok, []} when pgflow.cron_schedules does not exist" do
      assert {:error, :done} =
               TestRepo.transaction(fn ->
                 TestRepo.query!("DROP TABLE IF EXISTS pgflow.cron_schedules")
                 assert {:ok, []} = Backend.both_backends_active_slugs(TestRepo)
                 TestRepo.rollback(:done)
               end)
    end
  end

  defp schedule_pg_cron(job_name, opts) do
    active = Keyword.get(opts, :active, true)
    TestRepo.query!("SELECT cron.schedule($1, '0 * * * *', 'SELECT 1')", [job_name])

    unless active do
      TestRepo.query!("UPDATE cron.job SET active = false WHERE jobname = $1", [job_name])
    end

    :ok
  end

  defp insert_elixir_schedule(flow_slug, opts) do
    active = Keyword.get(opts, :active, true)

    TestRepo.query!(
      """
      INSERT INTO pgflow.cron_schedules (flow_slug, cron_expression, active)
      VALUES ($1, '0 * * * *', $2)
      """,
      [flow_slug, active]
    )

    :ok
  end
end
