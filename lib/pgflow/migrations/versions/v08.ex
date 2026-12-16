defmodule PgFlow.Migrations.Versions.V08 do
  @moduledoc """
  PgFlow extensions migration version 8.

  Adds the `pgflow.cron_schedules` table for the Elixir/OTP cron fallback and
  installs portable `pg_cron_available/0`, `schedule_cron/5`, and
  `unschedule_cron/2` SQL helpers.
  """

  use EctoEvolver.Version,
    otp_app: :pgflow,
    version: "08",
    sql_path: "pgflow_helpers/sql/versions"
end
