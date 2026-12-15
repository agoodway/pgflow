defmodule PgFlow.Migrations.Versions.V08Test do
  @moduledoc false
  use ExUnit.Case, async: true

  @up_path "priv/pgflow_helpers/sql/versions/v08/v08_up.sql"
  @down_path "priv/pgflow_helpers/sql/versions/v08/v08_down.sql"
  @up_statement_count 5
  @down_statement_count 4

  test "v08 is the current helpers version" do
    assert PgFlow.HelpersMigration.current_version() == 8
  end

  test "up migration preserves schema substitution, split boundaries, and function hardening" do
    up = File.read!(@up_path)
    statements = String.split(up, "\n\n--SPLIT--\n\n")

    assert length(statements) == @up_statement_count
    assert up =~ "CREATE TABLE IF NOT EXISTS $SCHEMA$.cron_schedules ("
    assert up =~ "CREATE INDEX IF NOT EXISTS idx_cron_schedules_due"
    assert up =~ "ON $SCHEMA$.cron_schedules (next_run_at)"
    assert up =~ "CREATE OR REPLACE FUNCTION $SCHEMA$.pg_cron_available()"
    assert up =~ "CREATE OR REPLACE FUNCTION $SCHEMA$.schedule_cron("
    assert up =~ "CREATE OR REPLACE FUNCTION $SCHEMA$.unschedule_cron("

    # cron_schedules intentionally has no FK to pgflow.flows
    [table_ddl | _] = statements
    refute table_ddl =~ "REFERENCES"

    function_statements =
      Enum.filter(statements, &String.contains?(&1, "CREATE OR REPLACE FUNCTION"))

    assert length(function_statements) == 3

    Enum.each(function_statements, fn stmt ->
      assert stmt =~ "SET search_path = ''"
      assert stmt =~ "SECURITY INVOKER"
      refute stmt =~ "SECURITY DEFINER"
    end)
  end

  test "down migration reversibly drops all V08 objects" do
    down = File.read!(@down_path)
    statements = String.split(down, "\n\n--SPLIT--\n\n")

    assert length(statements) == @down_statement_count
    assert down =~ "DROP FUNCTION IF EXISTS $SCHEMA$.unschedule_cron(text, text);"

    assert down =~
             "DROP FUNCTION IF EXISTS $SCHEMA$.schedule_cron(text, text, jsonb, text, text);"

    assert down =~ "DROP FUNCTION IF EXISTS $SCHEMA$.pg_cron_available();"
    assert down =~ "DROP TABLE IF EXISTS $SCHEMA$.cron_schedules;"
  end
end
