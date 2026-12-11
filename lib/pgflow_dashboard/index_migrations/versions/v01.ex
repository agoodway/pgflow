defmodule PgFlowDashboard.IndexMigrations.Versions.V01 do
  @moduledoc """
  Installs the original optional dashboard indexes, reusing existing indexes by name.
  """

  use EctoEvolver.Version,
    otp_app: :pgflow,
    version: "01",
    sql_path: "pgflow_dashboard_indexes/sql/versions"
end
