defmodule Mix.Tasks.PgflowDashboard.Gen.Indexes do
  @shortdoc "Generates a versioned migration for optional PgFlow dashboard indexes"

  @moduledoc """
  Generates a non-transactional Ecto wrapper for `PgFlowDashboard.IndexMigration`.
  Run it after the core schema is installed, both for new installations and
  when a release adds a new index version.

      mix pgflow_dashboard.gen.indexes
      mix ecto.migrate

  Use `--migrations-path` (or `-p`) to override `priv/repo/migrations`. Keep previous
  wrappers in that directory: their filenames determine the rollback target.
  The original unversioned dashboard index migration counts as V01.

  V01 adds status, progress and duration indexes. V02 adds the active task
  error index and trigram indexes for step and task errors, installing
  `pg_trgm` if necessary. Rollback leaves the shared extension installed.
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
    version = target |> Integer.to_string() |> String.pad_leading(2, "0")

    if previous >= target do
      Mix.raise(
        "A migration for PgFlow dashboard indexes V#{version} or newer already exists in #{dir}"
      )
    end

    Helpers.write_migration(
      args,
      "add_pgflow_dashboard_indexes_v#{version}",
      &migration(&1, version, target, previous)
    )
  end

  defp previous_version(dir) do
    dir
    |> Path.join("*_add_pgflow_dashboard_indexes*.exs")
    |> Path.wildcard()
    |> Enum.map(fn path ->
      case Regex.run(~r/^\d+_add_pgflow_dashboard_indexes(?:_v(\d+))?\.exs$/, Path.basename(path)) do
        [_, version] -> String.to_integer(version)
        [_legacy] -> 1
        nil -> 0
      end
    end)
    |> Enum.max(fn -> 0 end)
  end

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
