"""Timestamp parsing and Europe/Oslo conversion, including daylight saving time."""

import pytest
from pyspark.sql import functions as F

from builders import string_df, utc_strings
from energidata.timeutils import add_local_time, assert_utc_session, parse_offset_timestamp, parse_utc_timestamp


def _parse(spark, parser, values):
    df = string_df(spark, ["raw"], [{"raw": v} for v in values])
    return df.select(parser(F.col("raw")).alias("ts"))


def test_offset_timestamps_on_autumn_dst_day_are_distinct_utc_hours(spark):
    # 02:00 local happens twice on 25 Oct 2026; the offset tells the two apart.
    df = _parse(spark, parse_offset_timestamp, ["2026-10-25T02:00:00+02:00", "2026-10-25T02:00:00+01:00"])
    assert utc_strings(df, "ts") == ["2026-10-25 00:00", "2026-10-25 01:00"]


def test_offset_timestamps_around_spring_dst_gap_are_one_hour_apart(spark):
    # 01:00+01:00 and 03:00+02:00 are consecutive hours: local 02:00 does not exist.
    df = _parse(spark, parse_offset_timestamp, ["2026-03-29T01:00:00+01:00", "2026-03-29T03:00:00+02:00"])
    assert utc_strings(df, "ts") == ["2026-03-29 00:00", "2026-03-29 01:00"]


@pytest.mark.parametrize(
    "value",
    [
        "2026-01-15T10:00:00",  # offset missing: ambiguous on DST days, so rejected
        "2026-01-15 10:00:00+01:00",  # space instead of 'T'
        "not a timestamp",
        "",
        None,
    ],
)
def test_offset_parser_returns_null_for_invalid_input(spark, value):
    assert _parse(spark, parse_offset_timestamp, [value]).first().ts is None


def test_utc_parser_does_not_depend_on_offsets_or_dst(spark):
    df = _parse(spark, parse_utc_timestamp, ["2026-03-29T00:00", "2026-03-29T01:00", "2026-03-29T02:00"])
    assert utc_strings(df, "ts") == ["2026-03-29 00:00", "2026-03-29 01:00", "2026-03-29 02:00"]


@pytest.mark.parametrize("value", ["2026-03-29T00:00:00", "2026-03-29 00:00", "garbage", None])
def test_utc_parser_returns_null_for_invalid_input(spark, value):
    assert _parse(spark, parse_utc_timestamp, [value]).first().ts is None


def test_local_time_on_autumn_dst_day_repeats_hour_two(spark):
    utc_hours = ["2026-10-25T00:00", "2026-10-25T01:00", "2026-10-25T02:00"]
    df = add_local_time(_parse(spark, parse_utc_timestamp, utc_hours), "ts")
    rows = df.orderBy("ts").select(F.col("local_date").cast("string"), "local_hour").collect()
    assert [tuple(r) for r in rows] == [("2026-10-25", 2), ("2026-10-25", 2), ("2026-10-25", 3)]


def test_local_time_on_spring_dst_day_skips_hour_two(spark):
    utc_hours = ["2026-03-29T00:00", "2026-03-29T01:00"]
    df = add_local_time(_parse(spark, parse_utc_timestamp, utc_hours), "ts")
    assert [r.local_hour for r in df.orderBy("ts").collect()] == [1, 3]


def test_local_date_changes_at_local_midnight_not_utc_midnight(spark):
    # 23:00 UTC on 30 Nov is 00:00 on 1 Dec in Norway (winter time, UTC+1).
    df = add_local_time(_parse(spark, parse_utc_timestamp, ["2025-11-30T23:00"]), "ts")
    row = df.first()
    assert (str(row.local_date), row.local_hour) == ("2025-12-01", 0)


def test_assert_utc_session_rejects_other_time_zones(spark):
    spark.conf.set("spark.sql.session.timeZone", "Europe/Oslo")
    try:
        with pytest.raises(RuntimeError, match="expected UTC"):
            assert_utc_session(spark)
    finally:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
    assert_utc_session(spark)  # does not raise
