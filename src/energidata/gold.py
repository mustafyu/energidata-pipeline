"""Silver -> gold: analysis-ready tables.

  gold_hourly                  one row per hour with both price and weather (the base table)
  gold_price_by_hour_of_day    average price per local hour of day (0-23)
  gold_daily_price_weather     one row per local day: price statistics against weather
  gold_most_expensive_hours    the N most expensive hours, with the weather at the time

All aggregations use the local Europe/Oslo calendar from silver, so "hour of day" and
"day" mean what a person in Norway would expect, including on daylight saving days.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

WEATHER_MEASURES = ["temperature_c", "precipitation_mm", "wind_speed_ms", "cloud_cover_pct"]


def build_hourly(prices: DataFrame, weather: DataFrame) -> DataFrame:
    """Join silver prices and weather on the UTC hour.

    Inner join: only hours where both sources passed quality checks are included. Hours
    missing on either side are already listed in silver_quarantine, so nothing is lost silently.
    """
    return (
        prices.select("hour_utc", "local_date", "local_hour", "price_nok_per_kwh", "price_eur_per_kwh")
        .join(weather.select("hour_utc", *WEATHER_MEASURES), on="hour_utc", how="inner")
    )


def price_by_hour_of_day(hourly: DataFrame) -> DataFrame:
    """Average, min and max price for each local hour of the day."""
    return (
        hourly.groupBy("local_hour")
        .agg(
            F.round(F.avg("price_nok_per_kwh"), 4).alias("avg_price_nok_per_kwh"),
            F.min("price_nok_per_kwh").alias("min_price_nok_per_kwh"),
            F.max("price_nok_per_kwh").alias("max_price_nok_per_kwh"),
            F.count("*").alias("hours"),
        )
    )


def daily_price_weather(hourly: DataFrame) -> DataFrame:
    """One row per local day. `hours` is 23 or 25 on daylight saving days, which is correct."""
    return (
        hourly.groupBy("local_date")
        .agg(
            F.round(F.avg("price_nok_per_kwh"), 4).alias("avg_price_nok_per_kwh"),
            F.min("price_nok_per_kwh").alias("min_price_nok_per_kwh"),
            F.max("price_nok_per_kwh").alias("max_price_nok_per_kwh"),
            F.round(F.avg("temperature_c"), 2).alias("avg_temperature_c"),
            F.round(F.sum("precipitation_mm"), 2).alias("total_precipitation_mm"),
            F.round(F.avg("wind_speed_ms"), 2).alias("avg_wind_speed_ms"),
            F.count("*").alias("hours"),
        )
    )


def most_expensive_hours(hourly: DataFrame, n: int = 20) -> DataFrame:
    """The `n` most expensive hours, ranked 1..n. Ties are broken by time, so the result is deterministic."""
    rank = F.row_number().over(Window.orderBy(F.desc("price_nok_per_kwh"), F.asc("hour_utc")))
    return (
        hourly.withColumn("price_rank", rank)
        .filter(F.col("price_rank") <= n)
        .select("price_rank", "hour_utc", "local_date", "local_hour", "price_nok_per_kwh", *WEATHER_MEASURES)
    )
