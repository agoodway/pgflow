defmodule PgFlowDashboard.IndexMigrations.Versions.V02 do
  @moduledoc """
  Adds active task error lookups and trigram indexes for step and task errors.
  """

  use EctoEvolver.Version,
    otp_app: :pgflow,
    version: "02",
    sql_path: "pgflow_dashboard_indexes/sql/versions"
end
