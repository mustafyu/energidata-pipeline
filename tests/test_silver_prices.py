"""Bronze -> silver for prices: DST days, duplicates, missing hours and invalid values."""

import json

import pytest
from pyspark.sql import functions as F

from builders import autumn_dst_day_prices, bronze_prices, price_row, spring_dst_day_prices, utc_strings
from energidata.quality import DUPLICATE_HOUR_ERROR, MISSING_HOUR_ERROR
from energidata.silver import build_silver_prices


def _build(spark, rows):
    return build_silver_prices(bronze_prices(spark, rows))


def _errors(quarantine):
    """All error names in the quarantine, one entry per (row, error)."""
    return sorted(r.error for r in quarantine.select(F.explode("dq_errors").alias("error")).collect())


# --- Daylight saving time -----------------------------------------------------------

def test_spring_dst_day_has_23_valid_hours_and_no_local_hour_two(spark):
    result = _build(spark, spring_dst_day_prices())

    assert result.valid.count() == 23
    assert result.quarantine.count() == 0
    local_hours = [r.local_hour for r in result.valid.orderBy("hour_utc").collect()]
    assert local_hours == [0, 1] + list(range(3, 24))


def test_autumn_dst_day_has_25_valid_hours_and_local_hour_two_twice(spark):
    result = _build(spark, autumn_dst_day_prices())

    # The repeated 02:00 is two different UTC hours, so it is NOT a duplicate,
    # and the wrong time_end on the first 02:00 row has no effect.
    assert result.valid.count() == 25
    assert result.quarantine.count() == 0
    local_hours = [r.local_hour for r in result.valid.orderBy("hour_utc").collect()]
    assert local_hours == [0, 1, 2, 2] + list(range(3, 24))
    utc = utc_strings(result.valid)
    assert (utc[0], utc[-1]) == ("2026-10-24 22:00", "2026-10-25 22:00")


def test_real_source_records_from_autumn_dst_day_2025(spark):
    # Copied verbatim from hvakosterstrommen.no for 2025-10-26 (NO3), including the wrong time_end.
    rows = [
        price_row("2025-10-26T01:00:00+02:00", "0.05751", "0.00495", "11.6185", "2025-10-26T02:00:00+02:00"),
        price_row("2025-10-26T02:00:00+02:00", "0.04682", "0.00403", "11.6185", "2025-10-26T03:00:00+01:00"),
        price_row("2025-10-26T02:00:00+01:00", "0.0373", "0.00321", "11.6185", "2025-10-26T03:00:00+01:00"),
    ]
    result = _build(spark, rows)

    assert result.quarantine.count() == 0
    assert utc_strings(result.valid) == ["2025-10-25 23:00", "2025-10-26 00:00", "2025-10-26 01:00"]


# --- Duplicates ------------------------------------------------------------------------

def test_exact_duplicate_is_removed_and_one_copy_kept(spark):
    rows = [
        price_row("2026-01-15T10:00:00+01:00", source_file="b.json"),
        price_row("2026-01-15T10:00:00+01:00", source_file="a.json"),  # same hour, same values
    ]
    result = _build(spark, rows)

    assert result.quarantine.count() == 0
    kept = result.valid.collect()
    assert len(kept) == 1
    assert kept[0].source_file == "a.json"  # deterministic: lowest source_file wins


def test_conflicting_duplicates_are_all_quarantined(spark):
    rows = [
        price_row("2026-01-15T09:00:00+01:00"),
        price_row("2026-01-15T10:00:00+01:00", nok="0.5", eur="0.05"),
        price_row("2026-01-15T10:00:00+01:00", nok="0.6", eur="0.06"),  # same hour, different price
    ]
    result = _build(spark, rows)

    assert utc_strings(result.valid) == ["2026-01-15 08:00"]  # the clean hour is unaffected
    assert _errors(result.quarantine) == [DUPLICATE_HOUR_ERROR, DUPLICATE_HOUR_ERROR]


def test_same_wall_clock_time_with_different_offsets_is_not_a_duplicate(spark):
    rows = [price_row("2026-10-25T02:00:00+02:00"), price_row("2026-10-25T02:00:00+01:00", nok="0.6", eur="0.06")]
    result = _build(spark, rows)

    assert result.valid.count() == 2
    assert result.quarantine.count() == 0


# --- Missing hours -----------------------------------------------------------------------

def test_gap_in_hours_is_reported_as_missing_hours(spark):
    rows = [price_row(f"2026-01-15T{h:02d}:00:00+01:00") for h in (10, 11, 14)]
    result = _build(spark, rows)

    assert result.valid.count() == 3
    missing = result.quarantine.filter(F.array_contains("dq_errors", MISSING_HOUR_ERROR))
    assert utc_strings(missing) == ["2026-01-15 11:00", "2026-01-15 12:00"]  # 12:00 and 13:00 local
    assert missing.filter(F.col("raw_record").isNotNull()).count() == 0


def test_hour_with_an_invalid_row_is_not_also_reported_as_missing(spark):
    rows = [
        price_row("2026-01-15T10:00:00+01:00"),
        price_row("2026-01-15T11:00:00+01:00", nok="abc"),
        price_row("2026-01-15T12:00:00+01:00"),
    ]
    result = _build(spark, rows)

    assert _errors(result.quarantine) == ["price_nok_missing_or_out_of_range"]


# --- Invalid values --------------------------------------------------------------------

@pytest.mark.parametrize(
    "overrides, expected_error",
    [
        ({"time_start": "2026-01-15T10:00:00"}, "hour_utc_unparseable"),
        ({"time_start": "15.01.2026 10:00"}, "hour_utc_unparseable"),
        ({"time_start": None}, "hour_utc_unparseable"),
        ({"time_start": "2026-01-15T10:30:00+01:00"}, "hour_utc_not_on_the_hour"),
        ({"nok": "abc"}, "price_nok_missing_or_out_of_range"),
        ({"nok": None}, "price_nok_missing_or_out_of_range"),
        ({"nok": "NaN"}, "price_nok_missing_or_out_of_range"),
        ({"nok": "Infinity"}, "price_nok_missing_or_out_of_range"),
        ({"nok": "25.0", "eur": "2.5"}, "price_nok_missing_or_out_of_range"),
        ({"nok": "-2.0", "eur": "-0.2"}, "price_nok_missing_or_out_of_range"),
        ({"nok": "0.7"}, "price_nok_inconsistent_with_eur_and_rate"),
        ({"eur": None}, "price_nok_inconsistent_with_eur_and_rate"),
        ({"exr": "ten"}, "price_nok_inconsistent_with_eur_and_rate"),
    ],
)
def test_invalid_row_is_quarantined_with_reason_and_original_values(spark, overrides, expected_error):
    row = price_row(overrides.pop("time_start", "2026-01-15T10:00:00+01:00"), **overrides)
    result = _build(spark, [row])

    assert result.valid.count() == 0
    quarantined = result.quarantine.collect()
    assert len(quarantined) == 1
    assert expected_error in quarantined[0].dq_errors
    assert quarantined[0].source == "prices"
    # The original bronze values are kept as received, for inspection.
    raw = json.loads(quarantined[0].raw_record)
    assert raw["NOK_per_kWh"] == row["NOK_per_kWh"]
    assert raw["time_start"] == row["time_start"]


def test_small_negative_price_is_valid(spark):
    # Negative prices happen in the real market (-0.00569 NOK/kWh in this dataset).
    result = _build(spark, [price_row("2026-01-15T10:00:00+01:00", nok="-0.00569", eur="-0.000569")])

    assert result.valid.count() == 1
    assert result.quarantine.count() == 0
