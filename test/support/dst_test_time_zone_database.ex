defmodule PgFlow.Test.DSTTestTimeZoneDatabase do
  @moduledoc false
  @behaviour Calendar.TimeZoneDatabase

  @est %{std_offset: 0, utc_offset: -18_000, zone_abbr: "EST"}
  @edt %{std_offset: 3600, utc_offset: -18_000, zone_abbr: "EDT"}

  @impl true
  def time_zone_period_from_utc_iso_days(iso_days, "Test/DST") do
    case Calendar.ISO.naive_datetime_from_iso_days(iso_days) do
      {2026, 3, 8, hour, _, _, _} when hour < 7 -> {:ok, @est}
      {2026, 3, 8, _, _, _, _} -> {:ok, @edt}
      {2026, 11, 1, hour, _, _, _} when hour < 6 -> {:ok, @edt}
      {2026, 11, 1, _, _, _, _} -> {:ok, @est}
      _other -> {:ok, @est}
    end
  end

  def time_zone_period_from_utc_iso_days(iso_days, time_zone) do
    Calendar.UTCOnlyTimeZoneDatabase.time_zone_period_from_utc_iso_days(iso_days, time_zone)
  end

  @impl true
  def time_zone_periods_from_wall_datetime(naive_datetime, "Test/DST") do
    case naive_datetime do
      %NaiveDateTime{year: 2026, month: 3, day: 8, hour: 2} ->
        {:gap, {@est, ~N[2026-03-08 01:59:59.999999]}, {@edt, ~N[2026-03-08 03:00:00]}}

      %NaiveDateTime{year: 2026, month: 3, day: 8, hour: hour} when hour >= 3 ->
        {:ok, @edt}

      %NaiveDateTime{year: 2026, month: 11, day: 1, hour: 1} ->
        {:ambiguous, @edt, @est}

      %NaiveDateTime{year: 2026, month: 11, day: 1, hour: 0} ->
        {:ok, @edt}

      _other ->
        {:ok, @est}
    end
  end

  def time_zone_periods_from_wall_datetime(naive_datetime, time_zone) do
    Calendar.UTCOnlyTimeZoneDatabase.time_zone_periods_from_wall_datetime(
      naive_datetime,
      time_zone
    )
  end
end
