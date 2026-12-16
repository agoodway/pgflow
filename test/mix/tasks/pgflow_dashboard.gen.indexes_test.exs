defmodule Mix.Tasks.PgflowDashboard.Gen.IndexesTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureIO
  import PgFlow.Test.UpstreamUpgrade

  alias EctoEvolver.Adapters.Postgres
  alias Mix.Tasks.PgflowDashboard.Gen.Indexes
  alias PgFlow.TestRepo

  @moduletag :tmp_dir
  @version 9_000_000_208
  @base_indexes ~w(idx_runs_flow_status_started idx_runs_completed_at idx_step_states_status idx_step_tasks_status)

  test "generates one pinned migration per release of the index stream", %{tmp_dir: dir} do
    generate(dir)
    [file] = Path.wildcard(Path.join(dir, "*_pgflow_dashboard_indexes_v02.exs"))
    assert File.read!(file) =~ "PgFlowDashboard.IndexMigration.up(version: 2)"
    assert_raise Mix.Error, ~r/already/, fn -> generate(dir) end
    assert [file] == Path.wildcard(Path.join(dir, "*.exs"))
  end

  test "pins the rollback version from earlier migrations' contents, whatever their names",
       %{tmp_dir: dir} do
    legacy = ~s|execute "CREATE INDEX idx_runs_flow_status_started ON pgflow.runs (status)"|
    v01 = "def up, do: PgFlowDashboard.IndexMigration.up(version: 1)"

    for {name, source, previous} <- [
          {"20260101000000_create_users.exs", "create table(:users)", 0},
          {"20260101000000_add_pgflow_dashboard_indexes.exs", legacy, 1},
          {"20260101000000_renamed.exs", legacy, 1},
          {"2026/20260101000000_add_pgflow_dashboard_indexes.exs", legacy, 1},
          {"20260101000000_add_pgflow_dashboard_indexes_v01.exs", v01, 1}
        ] do
      case_dir = Path.join(dir, "case_#{System.unique_integer([:positive])}")
      path = Path.join(case_dir, name)
      File.mkdir_p!(Path.dirname(path))
      File.write!(path, source)

      assert generate(case_dir) =~ "to V#{previous}"
      [wrapper] = Path.wildcard(Path.join(case_dir, "*_pgflow_dashboard_indexes_v02.exs"))
      assert File.read!(wrapper) =~ "IndexMigration.down(version: #{previous})", name
    end
  end

  describe "concurrent index migrations" do
    @describetag :migration
    @describetag :integration

    test "fresh install and rollback leave core, helpers and legacy dashboard SQL untouched", %{
      tmp_dir: dir
    } do
      migration = compile_wrapper(dir)

      in_fixture(fixture!(), fn ->
        migrate!([:core_v03, :helpers_v07])
        assert index_version() == 0
        assert :ok = Ecto.Migrator.up(TestRepo, @version, migration, log: false)
        assert index_version() == 2
        assert Enum.all?(@base_indexes, &index_oid/1)
        assert_search_indexes()
        assert :ok = Ecto.Migrator.down(TestRepo, @version, migration, log: false)
        assert index_version() == 0
        refute scalar!("SELECT to_regclass('pgflow.dashboard_indexes_version') IS NOT NULL")
        refute Enum.any?(@base_indexes, &index_oid/1)
        assert search_indexes() == %{}
        assert index_oid("idx_runs_started_at")
        assert index_oid("idx_workers_heartbeat")
        assert core_version() == 3
        assert helpers_version() == 7
        refute scalar!("SELECT to_regclass('pgflow_dashboard.runs_with_progress') IS NOT NULL")
      end)
    end

    test "adopts legacy indexes without rebuilding them and rolls back only the search upgrade",
         %{tmp_dir: dir} do
      File.write!(
        Path.join(dir, "20260101000000_add_pgflow_dashboard_indexes.exs"),
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_runs_flow_status_started"
      )

      migration = compile_wrapper(dir)

      in_fixture(fixture!(), fn ->
        migrate!([:core_v03, :helpers_v07])

        TestRepo.query!(
          "CREATE INDEX idx_step_tasks_status ON pgflow.step_tasks (run_id, step_slug, status)"
        )

        oid = index_oid("idx_step_tasks_status")
        assert index_version() == 0
        assert :ok = Ecto.Migrator.up(TestRepo, @version, migration, log: false)
        assert index_version() == 2
        assert_search_indexes()
        assert :ok = Ecto.Migrator.down(TestRepo, @version, migration, log: false)
        assert index_version() == 1
        assert search_indexes() == %{}
        assert Enum.all?(@base_indexes, &index_oid/1)
        assert index_oid("idx_step_tasks_status") == oid
        assert :ok = Ecto.Migrator.up(TestRepo, @version, migration, log: false)
        assert index_version() == 2
        assert_search_indexes()
        assert index_oid("idx_step_tasks_status") == oid
      end)
    end

    test "rebuilds invalid indexes left by an interrupted build", %{tmp_dir: dir} do
      migration = compile_wrapper(dir)

      in_fixture(fixture!(), fn ->
        migrate!([:core_v03, :helpers_v07])
        TestRepo.query!("CREATE EXTENSION IF NOT EXISTS pg_trgm")

        leftovers = %{
          "idx_step_tasks_status" => "step_tasks (run_id, step_slug, status)",
          "idx_step_states_error_message_trgm" =>
            "step_states USING gin (error_message gin_trgm_ops) WHERE error_message IS NOT NULL"
        }

        for {name, definition} <- leftovers do
          TestRepo.query!("CREATE INDEX #{name} ON pgflow.#{definition}")

          TestRepo.query!(
            "UPDATE pg_index SET indisvalid = false WHERE indexrelid = to_regclass($1)",
            ["pgflow." <> name]
          )
        end

        assert :ok = Ecto.Migrator.up(TestRepo, @version, migration, log: false)
        assert_search_indexes()

        assert scalar!("""
               SELECT count(*) FROM pg_index
               WHERE NOT indisvalid AND indrelid::regclass::text LIKE 'pgflow.%'
               """) == 0

        assert Enum.all?(@base_indexes, &index_oid/1)
      end)
    end
  end

  defp generate(dir) do
    capture_io(fn -> Indexes.run(["--migrations-path", dir]) end)
  end

  defp compile_wrapper(dir) do
    generate(dir)
    [path] = Path.wildcard(Path.join(dir, "*_pgflow_dashboard_indexes_v02.exs"))
    [{migration, _}] = Code.compile_file(path)

    on_exit(fn ->
      :code.purge(migration)
      :code.delete(migration)
    end)

    migration
  end

  defp index_version do
    Postgres.get_version(TestRepo, "pgflow", {:view, "dashboard_indexes_version"})
  end

  defp index_oid(name), do: scalar!("SELECT to_regclass($1)::oid", ["pgflow." <> name])

  defp assert_search_indexes do
    indexes = search_indexes()
    assert indexes["idx_step_tasks_active_errors"] =~ "status <> 'completed'"

    definition = indexes["idx_step_states_error_message_trgm"]
    assert definition =~ "USING gin (error_message gin_trgm_ops)"
    assert definition =~ "WHERE (error_message IS NOT NULL)"

    # A trigram index on step_tasks would slow down every retry of a failing task.
    assert map_size(indexes) == 2
  end

  defp search_indexes do
    TestRepo.query!("""
    SELECT indexname, indexdef FROM pg_indexes
    WHERE schemaname = 'pgflow' AND indexname LIKE 'idx_step_%error%'
    """).rows
    |> Map.new(fn [name, definition] -> {name, definition} end)
  end
end
