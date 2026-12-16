defmodule PgFlow.Cron.ExpressionTest do
  use ExUnit.Case, async: false

  alias PgFlow.Cron.Expression
  alias PgFlow.Test.{DSTTestTimeZoneDatabase, FixedTimeZoneDatabase}

  setup do
    previous_database = Calendar.get_time_zone_database()
    on_exit(fn -> Calendar.put_time_zone_database(previous_database) end)
    :ok
  end

  describe "normalize_time_zone/1" do
    test "maps GMT and UTC aliases to Etc/UTC" do
      assert Expression.normalize_time_zone("GMT") == "Etc/UTC"
      assert Expression.normalize_time_zone("UTC") == "Etc/UTC"
    end

    test "leaves other IANA timezone names unchanged" do
      assert Expression.normalize_time_zone("Etc/UTC") == "Etc/UTC"
      assert Expression.normalize_time_zone("America/New_York") == "America/New_York"
      assert Expression.normalize_time_zone("Europe/London") == "Europe/London"
    end
  end

  describe "next_run_at/3" do
    test "returns a UTC instant strictly after now on exact minute boundaries" do
      now = ~U[2026-12-15 12:00:00Z]

      assert {:ok, ~U[2026-12-15 13:00:00Z]} = Expression.next_run_at("0 * * * *", "Etc/UTC", now)
      assert {:ok, ~U[2026-12-15 12:01:00Z]} = Expression.next_run_at("* * * * *", "Etc/UTC", now)
    end

    test "handles mid-minute, sub-second, and just-before-boundary timestamps" do
      assert {:ok, ~U[2026-12-15 13:00:00Z]} =
               Expression.next_run_at("0 * * * *", "Etc/UTC", ~U[2026-12-15 12:00:05Z])

      assert {:ok, ~U[2026-12-15 12:01:00Z]} =
               Expression.next_run_at("* * * * *", "Etc/UTC", ~U[2026-12-15 12:00:00.000001Z])

      assert {:ok, ~U[2026-12-15 13:00:00Z]} =
               Expression.next_run_at("0 * * * *", "Etc/UTC", ~U[2026-12-15 12:59:59.999999Z])
    end

    test "supports step expressions and standard macros" do
      now = ~U[2026-12-15 12:15:00Z]

      assert {:ok, ~U[2026-12-15 12:30:00Z]} =
               Expression.next_run_at("*/15 * * * *", "Etc/UTC", now)

      assert {:ok, ~U[2026-12-15 13:00:00Z]} =
               Expression.next_run_at("@hourly", "Etc/UTC", ~U[2026-12-15 12:00:00Z])

      assert {:ok, ~U[2026-12-16 00:00:00Z]} =
               Expression.next_run_at("@daily", "Etc/UTC", ~U[2026-12-15 00:00:00Z])

      assert {:ok, ~U[2026-12-15 12:00:01Z]} =
               Expression.next_run_at("@secondly", "Etc/UTC", ~U[2026-12-15 12:00:00Z])
    end

    test "normalizes GMT and UTC under UTCOnlyTimeZoneDatabase" do
      Calendar.put_time_zone_database(Calendar.UTCOnlyTimeZoneDatabase)
      now = ~U[2026-12-15 12:00:00Z]

      assert {:ok, ~U[2026-12-15 13:00:00Z]} = Expression.next_run_at("0 * * * *", "GMT", now)
      assert {:ok, ~U[2026-12-15 13:00:00Z]} = Expression.next_run_at("0 * * * *", "UTC", now)
    end

    test "evaluates non-UTC IANA timezones using the configured time zone database" do
      Calendar.put_time_zone_database(FixedTimeZoneDatabase)

      # 11:30Z is 07:30 EDT; next 08:00 EDT is 12:00Z
      assert {:ok, ~U[2026-12-15 12:00:00Z]} =
               Expression.next_run_at("0 8 * * *", "America/New_York", ~U[2026-12-15 11:30:00Z])

      # 12:00Z is exactly 08:00 EDT; strict-after-now advances to the next day
      assert {:ok, ~U[2026-12-16 12:00:00Z]} =
               Expression.next_run_at("0 8 * * *", "America/New_York", ~U[2026-12-15 12:00:00Z])
    end

    test "handles DST spring-forward gaps safely" do
      Calendar.put_time_zone_database(DSTTestTimeZoneDatabase)

      # 06:30Z is 01:30 EST; 02:30 local is in the spring-forward gap -> 03:00 EDT (07:00Z)
      assert {:ok, ~U[2026-03-08 07:00:00Z]} =
               Expression.next_run_at("30 2 * * *", "Test/DST", ~U[2026-03-08 06:30:00Z])
    end

    test "handles DST fall-back ambiguity strictly after now" do
      Calendar.put_time_zone_database(DSTTestTimeZoneDatabase)

      # Before first pass (00:30 EDT = 04:30Z): resolves to first 01:30 EDT (05:30Z)
      assert {:ok, ~U[2026-11-01 05:30:00Z]} =
               Expression.next_run_at("30 1 * * *", "Test/DST", ~U[2026-11-01 04:30:00Z])

      # During second pass (01:15 EST = 06:15Z): a late sweep must not repeat today's run
      assert {:ok, ~U[2026-11-02 06:30:00Z]} =
               Expression.next_run_at("30 1 * * *", "Test/DST", ~U[2026-11-01 06:15:00Z])
    end

    test "frequent schedules keep running through both passes of a repeated hour" do
      Calendar.put_time_zone_database(DSTTestTimeZoneDatabase)

      for {expression, now, next} <- [
            {"* * * * *", ~U[2026-11-01 05:59:00Z], ~U[2026-11-01 06:00:00Z]},
            {"*/15 * * * *", ~U[2026-11-01 05:45:00Z], ~U[2026-11-01 06:00:00Z]},
            {"0 * * * *", ~U[2026-11-01 05:00:00Z], ~U[2026-11-01 06:00:00Z]},
            {"0 * * * *", ~U[2026-11-01 06:00:00Z], ~U[2026-11-01 07:00:00Z]},
            # The skipped hour adds no extra run at 03:00.
            {"30 * * * *", ~U[2026-03-08 06:30:00Z], ~U[2026-03-08 07:30:00Z]}
          ] do
        assert {expression, {:ok, next}} ==
                 {expression, Expression.next_run_at(expression, "Test/DST", now)}
      end
    end

    test "matches pg_cron on day and step semantics" do
      # 2026-12-16 is a Wednesday.
      now = ~U[2026-12-16 12:00:00Z]

      for {expression, next} <- [
            # Either restricted day field matches.
            {"0 9 1 * 1", ~U[2026-12-21 09:00:00Z]},
            {"0 9 18 * 1", ~U[2026-12-18 09:00:00Z]},
            # A starred day field must match too.
            {"0 0 */2 * 1", ~U[2026-12-21 00:00:00Z]},
            {"0 0 1 */3 *", ~U[2027-01-01 00:00:00Z]},
            {"0 0 */2 * *", ~U[2026-12-17 00:00:00Z]},
            {"0 0 * * */3", ~U[2026-12-19 00:00:00Z]},
            {"0 0 * * 0-6/6", ~U[2026-12-19 00:00:00Z]},
            {"0  0 * *  0 ", ~U[2026-12-20 00:00:00Z]},
            {"0 0 * * 7", ~U[2026-12-20 00:00:00Z]}
          ] do
        assert {expression, {:ok, next}} ==
                 {expression, Expression.next_run_at(expression, "Etc/UTC", now)}
      end
    end

    test "rejects input that makes crontab raise or loop forever" do
      for expression <- [
            "*/2/3 * * * *",
            "0 0 L/2 * *",
            "0 0 * * 0L",
            "0 0 15W/2 * *",
            "0 0 * * 1#2#3",
            "1-5/x * * * *",
            "0 0 1 1 * 2030x",
            "0",
            "0 0 * *"
          ] do
        assert {expression, {:error, :invalid_expression}} ==
                 {expression, Expression.next_run_at(expression, "Etc/UTC")}
      end
    end

    test "returns errors for unsupported, invalid, nil, and impossible inputs" do
      Calendar.put_time_zone_database(Calendar.UTCOnlyTimeZoneDatabase)
      now = ~U[2026-12-15 12:00:00Z]

      assert {:error, :reboot_unsupported} = Expression.next_run_at("@reboot", "Etc/UTC", now)
      assert {:error, :invalid_expression} = Expression.next_run_at("not-a-cron", "Etc/UTC", now)
      assert {:error, :invalid_expression} = Expression.next_run_at("", "Etc/UTC", now)
      assert {:error, :invalid_expression} = Expression.next_run_at("60 * * * *", "Etc/UTC", now)
      assert {:error, :invalid_expression} = Expression.next_run_at(nil, "Etc/UTC", now)

      assert {:error, :invalid_timezone} = Expression.next_run_at("0 * * * *", nil, now)
      assert {:error, :invalid_timezone} = Expression.next_run_at("0 * * * *", "", now)

      assert {:error, :utc_only_time_zone_database} =
               Expression.next_run_at("0 * * * *", "America/New_York", now)

      Calendar.put_time_zone_database(FixedTimeZoneDatabase)
      assert {:error, _} = Expression.next_run_at("0 * * * *", "America/New_Yrok", now)

      assert {:error, :no_next_run} = Expression.next_run_at("0 0 31 2 *", "Etc/UTC", now)
    end

    test "defaults now to current UTC time" do
      before = DateTime.utc_now()
      assert {:ok, next_run} = Expression.next_run_at("* * * * *", "Etc/UTC")
      assert next_run.time_zone == "Etc/UTC"
      assert DateTime.compare(next_run, before) == :gt
    end
  end

  describe "next_run_at_or_nil/3" do
    test "returns DateTime on success and nil on any error" do
      Calendar.put_time_zone_database(Calendar.UTCOnlyTimeZoneDatabase)
      now = ~U[2026-12-15 12:00:00Z]

      assert ~U[2026-12-15 13:00:00Z] ==
               Expression.next_run_at_or_nil("0 * * * *", "Etc/UTC", now)

      assert is_nil(Expression.next_run_at_or_nil("@reboot", "Etc/UTC", now))
      assert is_nil(Expression.next_run_at_or_nil("not-a-cron", "Etc/UTC", now))
      assert is_nil(Expression.next_run_at_or_nil(nil, "Etc/UTC", now))
      assert is_nil(Expression.next_run_at_or_nil("0 * * * *", nil, now))
      assert is_nil(Expression.next_run_at_or_nil("0 * * * *", "America/New_York", now))
    end
  end
end
