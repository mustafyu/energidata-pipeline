"""Bronze -> silver transformations for prices and weather.

Both sources go through the same steps:
  1. standardise : parse timestamps to UTC, cast strings to numbers, rename to snake_case
  2. deduplicate : drop exact duplicates, flag conflicting duplicates for the same hour
  3. validate    : apply the row-level data quality rules
  4. split       : valid rows -> silver table, failing rows + missing hours -> quarantine

`build_silver_prices` and `build_silver_weather` are the entry points used by the
notebook and by the tests.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from energidata.quality import (
    MISSING_HOUR_ERROR,
    Rule,
    apply_rules,
    drop_exact_duplicates,
    find_missing_hours,
    flag_conflicting_duplicates,
    price_rules,
    weather_rules,
)
from energidata.timeutils import add_local_time, assert_utc_session, parse_offset_timestamp, parse_utc_timestamp

PRICE_RAW_COLUMNS = ["NOK_per_kWh", "EUR_per_kWh", "EXR", "time_start", "time_end"]
PRICE_VALUE_COLUMNS = ["price_nok_per_kwh", "price_eur_per_kwh", "eur_nok_rate"]

WEATHER_RAW_COLUMNS = ["time", "temperature_2m", "precipitation", "wind_speed_10m", "cloud_cover"]
WEATHER_VALUE_COLUMNS = ["temperature_c", "precipitation_mm", "wind_speed_ms", "cloud_cover_pct"]


@dataclass(frozen=True)
class SilverResult:
    """Output of a silver build: rows that passed every check, and rows that did not."""

    valid: DataFrame
    quarantine: DataFrame


def _try_double(col_name: str) -> Column:
    # try_cast returns NULL for text like 'abc' instead of failing the job (Spark ANSI mode).
    return F.expr(f"try_cast(`{col_name}` AS DOUBLE)")


def _raw_record(columns: list[str]) -> Column:
    """The original bronze values as a JSON string, so quarantined rows can be inspected as received.

    NULL fields are kept (as JSON null), because a missing value is often the reason for quarantine.
    """
    return F.to_json(F.struct(*columns), {"ignoreNullFields": "false"})


def standardise_prices(bronze: DataFrame) -> DataFrame:
    """Typed, renamed price rows. `time_end` is intentionally ignored.

    The hour is defined by `time_start` alone: the source has a known error where `time_end`
    is one hour off on the autumn daylight saving day (02:00+02:00 -> 03:00+01:00).
    """
    return bronze.select(
        parse_offset_timestamp(F.col("time_start")).alias("hour_utc"),
        _try_double("NOK_per_kWh").alias("price_nok_per_kwh"),
        _try_double("EUR_per_kWh").alias("price_eur_per_kwh"),
        _try_double("EXR").alias("eur_nok_rate"),
        _raw_record(PRICE_RAW_COLUMNS).alias("raw_record"),
        F.col("source_file"),
    )


def standardise_weather(bronze: DataFrame) -> DataFrame:
    """Typed, renamed weather rows. The source timestamps are in UTC (requested with timezone=GMT)."""
    return bronze.select(
        parse_utc_timestamp(F.col("time")).alias("hour_utc"),
        _try_double("temperature_2m").alias("temperature_c"),
        _try_double("precipitation").alias("precipitation_mm"),
        _try_double("wind_speed_10m").alias("wind_speed_ms"),
        _try_double("cloud_cover").alias("cloud_cover_pct"),
        _raw_record(WEATHER_RAW_COLUMNS).alias("raw_record"),
        F.col("source_file"),
    )


def _build(standardised: DataFrame, rules: list[Rule], value_cols: list[str], source: str) -> SilverResult:
    """Shared steps 2-4 for both sources."""
    checked = flag_conflicting_duplicates(
        apply_rules(drop_exact_duplicates(standardised, "hour_utc", value_cols), rules),
        "hour_utc",
    )

    valid = add_local_time(
        checked.filter(F.size("dq_errors") == 0).select("hour_utc", *value_cols, "source_file")
    )

    failed_rows = checked.filter(F.size("dq_errors") > 0).select(
        F.lit(source).alias("source"), "hour_utc", "dq_errors", "raw_record", "source_file"
    )
    missing_hours = find_missing_hours(checked).select(
        F.lit(source).alias("source"),
        "hour_utc",
        F.array(F.lit(MISSING_HOUR_ERROR)).alias("dq_errors"),
        F.lit(None).cast("string").alias("raw_record"),
        F.lit(None).cast("string").alias("source_file"),
    )
    return SilverResult(valid=valid, quarantine=failed_rows.unionByName(missing_hours))


def build_silver_prices(bronze: DataFrame) -> SilverResult:
    assert_utc_session(bronze.sparkSession)
    return _build(standardise_prices(bronze), price_rules(), PRICE_VALUE_COLUMNS, source="prices")


def build_silver_weather(bronze: DataFrame) -> SilverResult:
    assert_utc_session(bronze.sparkSession)
    return _build(standardise_weather(bronze), weather_rules(), WEATHER_VALUE_COLUMNS, source="weather")
