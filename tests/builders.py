"""Helpers that build small bronze DataFrames shaped exactly like the real sources.

Every bronze column is a string, just as in the bronze tables, so the tests go through
the same parsing and casting as production.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

PRICE_COLUMNS = ["NOK_per_kWh", "EUR_per_kWh", "EXR", "time_start", "time_end", "source_file"]
WEATHER_COLUMNS = ["time", "temperature_2m", "precipitation", "wind_speed_10m", "cloud_cover", "source_file"]


def price_row(time_start, nok="0.5", eur="0.05", exr="10.0", time_end=None, source_file="2026-01-15_NO3.json"):
    """One bronze price row. The defaults are valid and consistent (0.05 EUR x 10.0 = 0.5 NOK)."""
    return {
        "NOK_per_kWh": nok,
        "EUR_per_kWh": eur,
        "EXR": exr,
        "time_start": time_start,
        "time_end": time_end,
        "source_file": source_file,
    }


def weather_row(time, temperature="1.0", precipitation="0.0", wind="3.0", cloud="50",
                source_file="weather_trondheim_2026-01.csv"):
    """One bronze weather row (Open-Meteo, UTC timestamps without offset). Defaults are valid."""
    return {
        "time": time,
        "temperature_2m": temperature,
        "precipitation": precipitation,
        "wind_speed_10m": wind,
        "cloud_cover": cloud,
        "source_file": source_file,
    }


def string_df(spark: SparkSession, columns: list[str], rows: list[dict]) -> DataFrame:
    """A DataFrame of STRING columns, built from literals inside Spark.

    Unlike spark.createDataFrame(list), this needs no Python worker processes, which
    are slow to start on Windows. It makes the test suite several times faster.
    """
    if not rows:
        return spark.range(0).select(*[F.lit(None).cast("string").alias(c) for c in columns])
    structs = [F.struct(*[F.lit(row[c]).cast("string").alias(c) for c in columns]) for row in rows]
    return spark.range(1).select(F.inline(F.array(*structs)))


def bronze_prices(spark: SparkSession, rows: list[dict]) -> DataFrame:
    return string_df(spark, PRICE_COLUMNS, rows)


def bronze_weather(spark: SparkSession, rows: list[dict]) -> DataFrame:
    return string_df(spark, WEATHER_COLUMNS, rows)


def spring_dst_day_prices() -> list[dict]:
    """29 March 2026 as the source publishes it: 23 hours, clocks jump from 02:00 to 03:00."""
    starts = [f"2026-03-29T{h:02d}:00:00+01:00" for h in (0, 1)]
    starts += [f"2026-03-29T{h:02d}:00:00+02:00" for h in range(3, 24)]
    return [price_row(s, source_file="2026-03-29_NO3.json") for s in starts]


def autumn_dst_day_prices() -> list[dict]:
    """25 October 2026 as the source publishes it: 25 hours, 02:00 happens twice.

    Includes the real source error: the first 02:00 row has time_end 03:00+01:00
    (two hours later) instead of 02:00+01:00.
    """
    starts = [f"2026-10-25T{h:02d}:00:00+02:00" for h in (0, 1, 2)]
    starts += [f"2026-10-25T{h:02d}:00:00+01:00" for h in range(2, 24)]
    rows = [price_row(s, source_file="2026-10-25_NO3.json") for s in starts]
    rows[2]["time_end"] = "2026-10-25T03:00:00+01:00"
    return rows


def utc_strings(df: DataFrame, col: str = "hour_utc") -> list[str]:
    """Sorted timestamps as 'yyyy-MM-dd HH:mm' strings in UTC.

    Formatting in Spark (session time zone is UTC) avoids PySpark converting timestamps
    to the test machine's local time zone on collect().
    """
    return sorted(r[0] for r in df.select(F.date_format(col, "yyyy-MM-dd HH:mm")).collect())
