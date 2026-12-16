defmodule PgflowDemo.Repo.Migrations.UpgradePgflowHelpersV08 do
  @moduledoc """
  Adds PgFlow helpers V08, the Elixir cron scheduler's table and functions.

  The version is pinned so a later pgflow release cannot change this replayed step.
  """

  use Ecto.Migration

  def up, do: PgFlow.HelpersMigration.up(version: 8)

  def down do
    raise "PgFlow helpers V08 upgrade is forward-only; use the documented restore procedure"
  end
end
