defmodule Mix.Tasks.PgflowDashboard.Gen.Indexes do
  @shortdoc "Generates a versioned migration for optional PgFlow dashboard indexes"

  @moduledoc """
  Generates a non-transactional Ecto wrapper for `PgFlowDashboard.IndexMigration`.
  Run it after the core schema is installed, both for new installations and
  when a release adds a new index version.

      mix pgflow_dashboard.gen.indexes
      mix ecto.migrate

  Use `--migrations-path` (or `-p`) to override `priv/repo/migrations`. Keep previous
  wrappers in that directory: their contents determine the rollback target.
  The original unversioned dashboard index migration counts as V01.

  V01 adds status, progress and duration indexes. V02 adds the active task
  error index and a trigram index for step errors, installing `pg_trgm` if
  necessary. Rollback leaves the shared extension installed.
  """

  use Mix.Task

  alias Mix.Tasks.Pgflow.Helpers
  alias PgFlowDashboard.IndexMigration

  @impl Mix.Task
  def run(args) do
    {opts, []} =
      OptionParser.parse!(args,
        strict: [migrations_path: :string],
        aliases: [p: :migrations_path]
      )

    dir = Keyword.get(opts, :migrations_path, "priv/repo/migrations")
    previous = previous_version(dir)
    target = IndexMigration.current_version()
    version = Helpers.padded_version("", target)

    if previous >= target do
      Mix.raise(
        "A migration for PgFlow dashboard indexes V#{version} or newer already exists in #{dir}"
      )
    end

    Helpers.write_migration(
      args,
      "add_pgflow_dashboard_indexes_v#{version}",
      &migration(&1, version, target, previous),
      &message(&1, previous)
    )
  end

  # Reads migration contents, not filenames, so renamed or nested files still
  # count. Searches the same tree as `Ecto.Migrator`.
  defp previous_version(dir) do
    [dir, "**", "*.exs"]
    |> Path.join()
    |> Path.wildcard()
    |> Enum.map(&(&1 |> File.read!() |> index_version()))
    |> Enum.max(fn -> 0 end)
  end

  defp index_version(source) do
    case Regex.run(~r/PgFlowDashboard\.IndexMigration\.up\(version: (\d+)\)/, source) do
      [_, version] -> String.to_integer(version)
      nil -> if source =~ "idx_runs_flow_status_started", do: 1, else: 0
    end
  end

  defp message(filepath, previous) do
    """
    Generated migration: #{filepath}

    Rolling it back returns the dashboard indexes to V#{previous}#{rollback_note(previous)}

    Run the migration with:
        mix ecto.migrate
    """
  end

  defp rollback_note(0) do
    """
     and drops all of them.
    If an earlier migration, such as a squashed one, already created some of them,
    change `down(version: 0)` to `down(version: 1)` before migrating.\
    """
  end

  defp rollback_note(_previous), do: "."

  defp migration(app_module, version, target, previous) do
    """
    defmodule #{app_module}.Repo.Migrations.AddPgflowDashboardIndexesV#{version} do
      use Ecto.Migration

      @disable_ddl_transaction true
      @disable_migration_lock true

      def up, do: PgFlowDashboard.IndexMigration.up(version: #{target})
      def down, do: PgFlowDashboard.IndexMigration.down(version: #{previous})
    end
    """
  end
end
