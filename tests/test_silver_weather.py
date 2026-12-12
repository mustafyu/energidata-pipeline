"""Bronze -> silver for weather: UTC handling, duplicates, missing hours and invalid values."""

import pytest
from pyspark.sql import functions as F

from builders import bronze_weather, utc_strings, weather_row
from energidata.quality import DUPLICATE_HOUR_ERROR, MISSING_HOUR_ERROR
from energidata.silver import build_silver_weather


def _build(spark, rows):
    return build_silver_weather(bronze_weather(spark, rows))


def test_valid_rows_are_typed_and_get_local_time(spark):
    result = _build(spark, [weather_row("2026-01-15T09:00", temperature="-7.5", precipitation="0.4",
                                        wind="5.25", cloud="100")])

    row = result.valid.first()
    assert (row.temperature_c, row.precipitation_mm, row.wind_speed_ms, row.cloud_cover_pct) == (-7.5, 0.4, 5.25, 100.0)
    assert (str(row.local_date), row.local_hour) == ("2026-01-15", 10)  # UTC+1 in winter
    assert result.quarantine.count() == 0


def test_utc_hours_across_spring_dst_are_continuous(spark):
    # Weather is in UTC, so the DST change does not create a gap or a duplicate.
    rows = [weather_row(f"2026-03-29T{h:02d}:00") for h in range(0, 4)]
    result = _build(spark, rows)

    assert result.valid.count() == 4
    assert result.quarantine.count() == 0
    assert [r.local_hour for r in result.valid.orderBy("hour_utc").collect()] == [1, 3, 4, 5]


def test_exact_duplicate_is_removed_and_conflict_is_quarantined(spark):
    rows = [
        weather_row("2026-01-15T09:00", source_file="a.csv"),
        weather_row("2026-01-15T09:00", source_file="b.csv"),  # exact duplicate
        weather_row("2026-01-15T10:00", temperature="1.0"),
        weather_row("2026-01-15T10:00", temperature="2.0"),  # conflict
    ]
    result = _build(spark, rows)

    assert utc_strings(result.valid) == ["2026-01-15 09:00"]
    errors = [e for r in result.quarantine.collect() for e in r.dq_errors]
    assert errors == [DUPLICATE_HOUR_ERROR, DUPLICATE_HOUR_ERROR]


def test_gap_in_hours_is_reported_as_missing_hour(spark):
    result = _build(spark, [weather_row("2026-01-15T09:00"), weather_row("2026-01-15T11:00")])

    missing = result.quarantine.filter(F.array_contains("dq_errors", MISSING_HOUR_ERROR))
    assert utc_strings(missing) == ["2026-01-15 10:00"]


@pytest.mark.parametrize(
    "overrides, expected_error",
    [
        ({"time": "2026-01-15 09:00"}, "hour_utc_unparseable"),
        ({"time": "2026-01-15T09:15"}, "hour_utc_not_on_the_hour"),
        ({"temperature": "NaN"}, "temperature_c_missing_or_out_of_range"),
        ({"temperature": "55"}, "temperature_c_missing_or_out_of_range"),
        ({"temperature": ""}, "temperature_c_missing_or_out_of_range"),
        ({"precipitation": "-0.1"}, "precipitation_mm_missing_or_out_of_range"),
        ({"wind": None}, "wind_speed_ms_missing_or_out_of_range"),
        ({"cloud": "150"}, "cloud_cover_pct_missing_or_out_of_range"),
    ],
)
def test_invalid_row_is_quarantined_with_reason(spark, overrides, expected_error):
    row = weather_row(overrides.pop("time", "2026-01-15T09:00"), **overrides)
    result = _build(spark, [row])

    assert result.valid.count() == 0
    quarantined = result.quarantine.collect()
    assert len(quarantined) == 1
    assert quarantined[0].dq_errors == [expected_error]  # exactly one reason, no follow-on errors
    assert quarantined[0].source == "weather"


def test_row_with_several_problems_lists_every_reason(spark):
    result = _build(spark, [weather_row("2026-01-15T09:00", temperature="999", cloud="-5")])

    assert sorted(result.quarantine.first().dq_errors) == [
        "cloud_cover_pct_missing_or_out_of_range",
        "temperature_c_missing_or_out_of_range",
    ]
