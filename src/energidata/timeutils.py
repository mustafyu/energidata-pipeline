"""Timestamp parsing and time zone handling.

Convention used in the whole pipeline:
  * `hour_utc` (TIMESTAMP, UTC) is the single canonical time column. It is unambiguous,
    so it is what tables are joined and deduplicated on.
  * `local_date` / `local_hour` (Europe/Oslo) are derived from it, for reporting only.
    On the spring daylight saving day local hour 2 does not exist; on the autumn day it
    appears twice, for two different UTC hours. That is correct, not a bug.

The Spark session time zone must be UTC (see `assert_utc_session`), otherwise
Spark's date and hour functions would silently use a different zone.
"""

from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as F

LOCAL_TZ = "Europe/Oslo"

_UTC_NAMES = {"UTC", "Etc/UTC", "GMT", "Etc/GMT", "Z"}


def assert_utc_session(spark: SparkSession) -> None:
    """Fail fast if the Spark session time zone is not UTC."""
    tz = spark.conf.get("spark.sql.session.timeZone")
    if tz not in _UTC_NAMES:
        raise RuntimeError(
            f"spark.sql.session.timeZone is '{tz}', expected UTC. "
            "Run spark.conf.set('spark.sql.session.timeZone', 'UTC') first."
        )


def parse_offset_timestamp(col: Column) -> Column:
    """Parse an ISO 8601 timestamp with an explicit UTC offset, e.g. '2025-10-26T02:00:00+01:00'.

    The offset is required, which is what makes daylight saving time unambiguous:
    02:00+02:00 and 02:00+01:00 on the autumn DST day are two different instants.
    Returns NULL (instead of failing) for anything that does not match, so it can be quarantined.
    """
    return F.try_to_timestamp(col, F.lit("yyyy-MM-dd'T'HH:mm:ssXXX"))


def parse_utc_timestamp(col: Column) -> Column:
    """Parse a timestamp without an offset that is known to be UTC, e.g. '2026-03-29T00:00'.

    The UTC offset is appended explicitly so that the result never depends on the session time zone.
    """
    return F.try_to_timestamp(F.concat(col, F.lit("+00:00")), F.lit("yyyy-MM-dd'T'HH:mmXXX"))


def add_local_time(df, ts_col: str = "hour_utc"):
    """Add `local_date` and `local_hour` in Europe/Oslo, derived from a UTC timestamp column."""
    local = F.from_utc_timestamp(F.col(ts_col), LOCAL_TZ)
    return df.withColumn("local_date", F.to_date(local)).withColumn("local_hour", F.hour(local))
