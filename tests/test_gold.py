"""Silver -> gold: the hourly join and the aggregate tables."""

from builders import autumn_dst_day_prices, bronze_prices, bronze_weather, price_row, utc_strings, weather_row
from energidata.gold import build_hourly, daily_price_weather, most_expensive_hours, price_by_hour_of_day
from energidata.silver import build_silver_prices, build_silver_weather


def _silver(spark, price_rows, weather_rows):
    prices = build_silver_prices(bronze_prices(spark, price_rows)).valid
    weather = build_silver_weather(bronze_weather(spark, weather_rows)).valid
    return prices, weather


def test_hourly_join_keeps_only_hours_present_in_both_sources(spark):
    # Prices 10:00-12:00 local = 09:00-11:00 UTC. Weather 10:00-12:00 UTC.
    price_rows = [price_row(f"2026-01-15T{h:02d}:00:00+01:00") for h in (10, 11, 12)]
    weather_rows = [weather_row(f"2026-01-15T{h:02d}:00") for h in (10, 11, 12)]

    hourly = build_hourly(*_silver(spark, price_rows, weather_rows))

    assert utc_strings(hourly) == ["2026-01-15 10:00", "2026-01-15 11:00"]


def test_daily_table_counts_25_hours_on_autumn_dst_day(spark):
    weather_rows = [weather_row(f"2026-10-{d}T{h:02d}:00") for d, hours in (("24", [22, 23]), ("25", range(0, 23)))
                    for h in hours]
    hourly = build_hourly(*_silver(spark, autumn_dst_day_prices(), weather_rows))

    days = daily_price_weather(hourly).collect()
    assert [(str(d.local_date), d.hours) for d in days] == [("2026-10-25", 25)]


def test_price_by_hour_of_day_averages_both_hour_twos_on_autumn_dst_day(spark):
    prices = autumn_dst_day_prices()
    prices[2].update(NOK_per_kWh="1.0", EUR_per_kWh="0.1")  # first 02:00
    prices[3].update(NOK_per_kWh="2.0", EUR_per_kWh="0.2")  # second 02:00
    weather_rows = [weather_row(f"2026-10-{d}T{h:02d}:00") for d, hours in (("24", [22, 23]), ("25", range(0, 23)))
                    for h in hours]
    hourly = build_hourly(*_silver(spark, prices, weather_rows))

    by_hour = {r.local_hour: r for r in price_by_hour_of_day(hourly).collect()}
    assert len(by_hour) == 24
    assert (by_hour[2].hours, by_hour[2].avg_price_nok_per_kwh) == (2, 1.5)


def test_most_expensive_hours_ranks_ties_by_time_and_limits_to_n(spark):
    price_rows = [
        price_row("2026-01-15T08:00:00+01:00", nok="3.0", eur="0.3"),
        price_row("2026-01-15T09:00:00+01:00", nok="5.0", eur="0.5"),
        price_row("2026-01-15T10:00:00+01:00", nok="5.0", eur="0.5"),  # tie with 09:00
        price_row("2026-01-15T11:00:00+01:00", nok="1.0", eur="0.1"),
    ]
    weather_rows = [weather_row(f"2026-01-15T{h:02d}:00") for h in (7, 8, 9, 10)]
    hourly = build_hourly(*_silver(spark, price_rows, weather_rows))

    top = most_expensive_hours(hourly, n=3).orderBy("price_rank").collect()
    assert [(r.price_rank, r.local_hour, r.price_nok_per_kwh) for r in top] == [(1, 9, 5.0), (2, 10, 5.0), (3, 8, 3.0)]
