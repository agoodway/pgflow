defmodule PgFlowDashboard.IndexMigration do
  @moduledoc """
  Manages optional indexes on the core `pgflow` tables independently of
  worker requirements and the historical `PgFlowDashboard.Migration` views.

  Generate a pinned Ecto migration with `mix pgflow_dashboard.gen.indexes`.
  The wrapper disables the DDL transaction and migration lock because
  PostgreSQL builds and drops these indexes concurrently.

  EctoEvolver tracks the version on the `pgflow.dashboard_indexes_version`
  view. V01 covers the original dashboard indexes that core and helpers do not
  already install, and V02 adds run search.
  """

  @dialyzer :no_match

  use EctoEvolver,
    otp_app: :pgflow,
    default_prefix: "pgflow",
    versions: [
      PgFlowDashboard.IndexMigrations.Versions.V01,
      PgFlowDashboard.IndexMigrations.Versions.V02
    ],
    tracking_object: {:view, "dashboard_indexes_version"}
end
