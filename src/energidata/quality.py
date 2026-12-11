"""Data quality rules and the generic checks that apply them.

Each rule is a named boolean condition that is True when a row is OK. A row
that fails one or more rules gets the rule names in its `dq_errors` array and goes
to the quarantine table. Nothing is dropped silently.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

# --- Plausibility bounds --------------------------------------------------------
# These are sanity limits, not market rules: values outside them almost certainly
# mean a unit mix-up or a broken source record, not a real observation.
PRICE_NOK_PER_KWH_MIN = -1.0
PRICE_NOK_PER_KWH_MAX = 10.0
# The source rounds prices to 5 decimals, so NOK = EUR x rate only holds approximately.
NOK_EUR_TOLERANCE = 0.001

TEMPERATURE_C_RANGE = (-50.0, 40.0)
PRECIPITATION_MM_RANGE = (0.0, 100.0)
WIND_SPEED_MS_RANGE = (0.0, 75.0)
CLOUD_COVER_PCT_RANGE = (0.0, 100.0)

DUPLICATE_HOUR_ERROR = "duplicate_hour_conflicting_values"
MISSING_HOUR_ERROR = "missing_hour"


@dataclass(frozen=True)
class Rule:
    """A row-level check.

    `condition` builds a Column that is True when the row passes. `name` is the error
    recorded in `dq_errors` when it does not, so it describes the failure.
    """

    name: str
    condition: Callable[[], Column]


def _on_the_hour(col: str) -> Column:
    # A NULL timestamp passes here; it is already reported by the "unparseable" rule.
    return F.col(col).isNull() | (F.date_trunc("hour", F.col(col)) == F.col(col))


def _in_range(col: str, low: float, high: float) -> Column:
    # NULL fails via apply_rules; NaN and Infinity fail because Spark sorts NaN above every number.
    return F.col(col).between(low, high)


def price_rules() -> list[Rule]:
    """Rules for silver prices. Built lazily because Columns need an active Spark session."""
    return [
        Rule("hour_utc_unparseable", lambda: F.col("hour_utc").isNotNull()),
        Rule("hour_utc_not_on_the_hour", lambda: _on_the_hour("hour_utc")),
        Rule(
            "price_nok_missing_or_out_of_range",
            lambda: _in_range("price_nok_per_kwh", PRICE_NOK_PER_KWH_MIN, PRICE_NOK_PER_KWH_MAX),
        ),
        Rule(
            "price_nok_inconsistent_with_eur_and_rate",
            # A missing NOK price passes here; it is already reported by the rule above.
            # A missing EUR price or exchange rate fails, because the comparison is NULL.
            lambda: F.col("price_nok_per_kwh").isNull()
            | (
                F.abs(F.col("price_nok_per_kwh") - F.col("price_eur_per_kwh") * F.col("eur_nok_rate"))
                <= NOK_EUR_TOLERANCE
            ),
        ),
    ]


def weather_rules() -> list[Rule]:
    """Rules for silver weather. Every measurement is required and must be physically plausible."""
    return [
        Rule("hour_utc_unparseable", lambda: F.col("hour_utc").isNotNull()),
        Rule("hour_utc_not_on_the_hour", lambda: _on_the_hour("hour_utc")),
        Rule("temperature_c_missing_or_out_of_range", lambda: _in_range("temperature_c", *TEMPERATURE_C_RANGE)),
        Rule(
            "precipitation_mm_missing_or_out_of_range",
            lambda: _in_range("precipitation_mm", *PRECIPITATION_MM_RANGE),
        ),
        Rule("wind_speed_ms_missing_or_out_of_range", lambda: _in_range("wind_speed_ms", *WIND_SPEED_MS_RANGE)),
        Rule(
            "cloud_cover_pct_missing_or_out_of_range",
            lambda: _in_range("cloud_cover_pct", *CLOUD_COVER_PCT_RANGE),
        ),
    ]


def apply_rules(df: DataFrame, rules: list[Rule]) -> DataFrame:
    """Add a `dq_errors` array with the names of every rule the row fails (empty if none)."""
    # A condition that evaluates to NULL (for example a comparison with a NULL value) counts as a failure.
    failures = [F.when(~F.coalesce(rule.condition(), F.lit(False)), F.lit(rule.name)) for rule in rules]
    return df.withColumn("dq_errors", F.filter(F.array(*failures), lambda e: e.isNotNull()))


def drop_exact_duplicates(df: DataFrame, key: str, value_cols: list[str]) -> DataFrame:
    """Remove rows that repeat both the key and every value, keeping one per group.

    These carry no new information, for example the same day uploaded twice. The kept row
    is the one with the lowest `source_file`, so the result is deterministic.
    Rows with a NULL key are never collapsed: they are all kept for quarantine.
    """
    window = Window.partitionBy(key, *value_cols).orderBy("source_file")
    return (
        df.withColumn("_dup_rank", F.row_number().over(window))
        .filter((F.col("_dup_rank") == 1) | F.col(key).isNull())
        .drop("_dup_rank")
    )


def flag_conflicting_duplicates(df: DataFrame, key: str) -> DataFrame:
    """Flag every row whose key appears more than once (after exact duplicates are removed).

    The source gave two different answers for the same hour; we do not guess which one
    is right, so all of them go to quarantine. Needs the `dq_errors` column from apply_rules.
    """
    rows_per_key = F.count(F.lit(1)).over(Window.partitionBy(key))
    is_conflict = F.col(key).isNotNull() & (rows_per_key > 1)
    return df.withColumn(
        "dq_errors",
        F.when(is_conflict, F.array_union("dq_errors", F.array(F.lit(DUPLICATE_HOUR_ERROR)))).otherwise(
            F.col("dq_errors")
        ),
    )


def find_missing_hours(df: DataFrame, key: str = "hour_utc") -> DataFrame:
    """Return the hours between the first and last hour in `df` that have no row at all.

    Hours that do have a row, even an invalid one, are not reported here: those rows are
    already in quarantine with a more specific reason.
    """
    bounds = df.agg(F.min(key).alias("first_hour"), F.max(key).alias("last_hour"))
    expected = bounds.select(
        F.explode(F.sequence("first_hour", "last_hour", F.expr("INTERVAL 1 HOUR"))).alias(key)
    )
    present = df.select(key).where(F.col(key).isNotNull()).distinct()
    return expected.join(present, on=key, how="left_anti")
