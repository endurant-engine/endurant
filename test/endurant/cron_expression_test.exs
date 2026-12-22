defmodule Endurant.CronExpressionTest do
  use ExUnit.Case, async: false

  alias Endurant.CronExpression

  test "ranges and steps include endpoints and normalize Sunday" do
    assert {:ok, expr} = CronExpression.parse("1-5/2,10 1-3 */4 * * 5-7")
    assert expr.seconds == MapSet.new([1, 3, 5, 10])
    assert expr.minutes == MapSet.new(1..3)
    assert expr.hours == MapSet.new(0..23//4)
    assert expr.day_of_week == MapSet.new([5, 6, 0])

    for field <- ["1,,2", ",2", "1,", "*,bogus", "1,*", "*/2,3", "5-3", "5-60", "1-5/0"] do
      assert {:error, :invalid_cron_expression} = CronExpression.parse("#{field} * * * * *")
    end
  end

  test "finds sparse calendar matches and terminates on impossible dates" do
    assert {:ok, annual} = CronExpression.parse("0 0 1 1 *")

    assert {:ok, ~U[2027-01-01 00:00:00Z]} =
             CronExpression.next_after(annual, ~U[2026-01-01 00:00:00Z], "Etc/UTC")

    assert {:ok, leap} = CronExpression.parse("0 0 29 2 *")

    assert {:ok, ~U[2104-02-29 00:00:00Z]} =
             CronExpression.next_after(leap, ~U[2096-02-29 00:00:00Z], "Etc/UTC")

    assert {:ok, never} = CronExpression.parse("0 0 31 2 *")

    assert {:error, :no_next_time} =
             CronExpression.next_after(never, DateTime.utc_now(), "Etc/UTC")
  end

  defmodule ZoneDB do
    @behaviour Calendar.TimeZoneDatabase
    @winter %{utc_offset: 0, std_offset: 0, zone_abbr: "STD"}
    @summer %{utc_offset: 0, std_offset: 3600, zone_abbr: "DST"}
    @impl true
    def time_zone_period_from_utc_iso_days(_days, "Etc/UTC"),
      do: {:ok, %{@winter | zone_abbr: "UTC"}}

    def time_zone_period_from_utc_iso_days(days, "Test/Zone") do
      from = Calendar.ISO.naive_datetime_to_iso_days(2026, 3, 29, 1, 0, 0, {0, 0})
      until = Calendar.ISO.naive_datetime_to_iso_days(2026, 10, 25, 1, 0, 0, {0, 0})
      {:ok, if(days >= from and days < until, do: @summer, else: @winter)}
    end

    @impl true
    def time_zone_periods_from_wall_datetime(dt, "Test/Zone") do
      cond do
        NaiveDateTime.compare(dt, ~N[2026-03-29 01:00:00]) == :lt ->
          {:ok, @winter}

        NaiveDateTime.compare(dt, ~N[2026-03-29 02:00:00]) == :lt ->
          {:gap, {@winter, ~N[2026-03-29 01:00:00]}, {@summer, ~N[2026-03-29 02:00:00]}}

        NaiveDateTime.compare(dt, ~N[2026-10-25 01:00:00]) == :lt ->
          {:ok, @summer}

        NaiveDateTime.compare(dt, ~N[2026-10-25 02:00:00]) == :lt ->
          {:ambiguous, @summer, @winter}

        true ->
          {:ok, @winter}
      end
    end
  end

  test "skips a missing local time and chooses only the first repeated time" do
    previous = Calendar.get_time_zone_database()
    Calendar.put_time_zone_database(ZoneDB)
    on_exit(fn -> Calendar.put_time_zone_database(previous) end)
    {:ok, expr} = CronExpression.parse("30 1 * * *")

    assert {:ok, ~U[2026-03-30 00:30:00Z]} =
             CronExpression.next_after(expr, ~U[2026-03-29 00:00:00Z], "Test/Zone")

    assert {:ok, ~U[2026-10-25 00:30:00Z]} =
             CronExpression.next_after(expr, ~U[2026-10-25 00:00:00Z], "Test/Zone")

    for start <- [~U[2026-10-25 00:30:00Z], ~U[2026-10-25 01:05:00Z]] do
      assert {:ok, ~U[2026-10-26 01:30:00Z]} = CronExpression.next_after(expr, start, "Test/Zone")
    end
  end
end
