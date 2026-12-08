from datetime import date, datetime
from decimal import Decimal

import pytest

from generalization.source_v2.stage2_daily_aggregate import (
    DailyAggregateClarification,
    Stage2Measure,
    prepare_stage2_daily_counts,
    validate_stage2_count_measures,
)


_RELATION = ("logistics", "Shipments")
_COLUMNS = {
    "day": "date",
    "event_at": "timestamp(3) with time zone",
    "buyer_id": "bigint",
    "amount": "numeric(38,10)",
    "arrival": "date",
    "label": "character varying(40)",
    "status": "text",
    "attributes": "jsonb",
}
_REGISTRY = {_RELATION: _COLUMNS}
_ROWS = Stage2Measure("shipments", "count")
_BUYERS = Stage2Measure("buyers", "count_distinct", "buyer_id")


def test_row_count_and_distinct_count_on_observed_days():
    silver = (
        {"day": "2026-05-03", "buyer_id": None},
        {"day": date(2026, 5, 1), "buyer_id": 7},
        {"day": "2026-05-01", "buyer_id": 7},
        {"day": "2026-05-01", "buyer_id": 8},
        {"day": "2026-05-01", "buyer_id": None},
        {"day": "2026-05-04", "buyer_id": 7},
    )
    assert validate_stage2_count_measures(_COLUMNS, (_ROWS, _BUYERS)) is None
    assert prepare_stage2_daily_counts(_REGISTRY, _RELATION, iter(silver), date_column="day", measures=(_ROWS, _BUYERS)) == (
        ("2026-05-01", {"shipments": 4, "buyers": 2}),
        ("2026-05-03", {"shipments": 1, "buyers": 0}),
        ("2026-05-04", {"shipments": 1, "buyers": 1}),
    )


def test_count_star_only_reads_the_day_and_empty_input_has_no_groups():
    options = {"date_column": "day", "measures": (_ROWS,)}
    assert prepare_stage2_daily_counts(_REGISTRY, _RELATION, [], **options) == ()
    assert prepare_stage2_daily_counts(
        _REGISTRY, _RELATION, [{"day": "2026-05-01", "buyer_id": None}, {"day": "2026-05-01"}], **options,
    ) == (("2026-05-01", {"shipments": 2}),)


@pytest.mark.parametrize(("column", "values", "count"), [
    ("buyer_id", (1, 1, -1, 0), 3),
    ("amount", (1, Decimal("1.00"), Decimal("1.0000000001"), 0, Decimal("-0.00")), 3),
    ("arrival", (date(2024, 2, 29), "2024-02-29", "2024-03-01"), 2),
    ("label", ("A", "A", "a", "A ", "", "é", "e\u0301"), 6),
])
def test_distinct_keys_follow_the_registered_scalar_type(column, values, count):
    silver = ({"day": "2026-05-01", column: value} for value in values)
    assert prepare_stage2_daily_counts(
        _REGISTRY, _RELATION, silver, date_column="day", measures=(Stage2Measure("unique", "count_distinct", column),),
    ) == (("2026-05-01", {"unique": count}),)


@pytest.mark.parametrize(("column", "value", "reason"), [
    ("buyer_id", True, "invalid_distinct_value"),
    ("buyer_id", Decimal("1"), "invalid_distinct_value"),
    ("buyer_id", "1", "invalid_distinct_value"),
    ("amount", 1.0, "invalid_distinct_value"),
    ("amount", True, "invalid_distinct_value"),
    ("amount", "1.0", "invalid_distinct_value"),
    ("amount", Decimal("sNaN"), "invalid_distinct_value"),
    ("amount", Decimal("Infinity"), "invalid_distinct_value"),
    ("arrival", datetime(2026, 5, 1), "invalid_iso_date"),
    ("arrival", "20260501", "invalid_iso_date"),
    ("label", b"buyer", "invalid_distinct_value"),
    ("label", "buy\x00er", "invalid_distinct_value"),
])
def test_distinct_rejects_values_outside_the_registered_scalar_type(column, value, reason):
    with pytest.raises(ValueError, match=f"^row 1: {reason}$"):
        prepare_stage2_daily_counts(
            _REGISTRY, _RELATION, [{"day": "2026-05-01", column: value}],
            date_column="day", measures=(Stage2Measure("unique", "count_distinct", column),),
        )


@pytest.mark.parametrize(("row", "reason"), [
    ({"day": "2026-05-01"}, "selected_column_missing"),
    ({"buyer_id": None}, "selected_column_missing"),
    ({"day": None, "buyer_id": 1}, "selected_value_null"),
    (None, "silver_row_mapping_required"),
])
def test_missing_values_and_null_days_fail(row, reason):
    with pytest.raises(ValueError, match=f"^row 1: {reason}$"):
        prepare_stage2_daily_counts(_REGISTRY, _RELATION, [row], date_column="day", measures=(_BUYERS,))


@pytest.mark.parametrize(("measures", "reason"), [
    ((), "count_measures_required"),
    ([_ROWS], "count_measures_required"),
    ((None,), "invalid_count_measure"),
    ((Stage2Measure("", "count"),), "invalid_count_measure"),
    ((Stage2Measure("day", "count"),), "invalid_count_measure"),
    ((Stage2Measure("a b", "count"),), "invalid_count_measure"),
    ((_ROWS, Stage2Measure("shipments", "count_distinct", "buyer_id")), "duplicate_count_measure_name"),
    ((Stage2Measure("n", "sum", "buyer_id"),), "unsupported_count_operation"),
    ((Stage2Measure("n", "count", "buyer_id"),), "count_column_not_allowed"),
    ((Stage2Measure("n", "count_distinct"),), "registered_scalar_distinct_column_required"),
    ((Stage2Measure("n", "count_distinct", "BUYER_ID"),), "registered_scalar_distinct_column_required"),
    ((Stage2Measure("n", "count_distinct", "attributes"),), "registered_scalar_distinct_column_required"),
    ((Stage2Measure("n", "count_distinct", "event_at"),), "registered_scalar_distinct_column_required"),
])
def test_count_measure_bindings_are_validated_before_reading(measures, reason):
    def unreadable():
        pytest.fail("Silver rows were read before validating measure bindings")
        yield

    with pytest.raises(DailyAggregateClarification, match=f"^{reason}$"):
        validate_stage2_count_measures(_COLUMNS, measures)
    with pytest.raises(DailyAggregateClarification, match=f"^{reason}$"):
        prepare_stage2_daily_counts(_REGISTRY, _RELATION, unreadable(), date_column="day", measures=measures)


@pytest.mark.parametrize(("options", "reason"), [
    ({"date_column": "missing"}, "registered_postgres_date_required"),
    ({"date_column": "event_at"}, "iana_timezone_required"),
    ({"timezone": "UTC"}, "timezone_not_allowed_for_date"),
    ({"filter_value": "open"}, "filter_column_and_value_required"),
    ({"filter_column": "buyer_id", "filter_value": "7"}, "registered_postgres_text_filter_required"),
    ({"filter_column": "status", "filter_value": 1}, "invalid_text_filter_literal"),
])
def test_day_and_filter_bindings_are_validated_before_reading(options, reason):
    def unreadable():
        pytest.fail("Silver rows were read before validating day and filter bindings")
        yield

    with pytest.raises(DailyAggregateClarification, match=f"^{reason}$"):
        prepare_stage2_daily_counts(
            _REGISTRY, _RELATION, unreadable(), measures=(_ROWS,), **{"date_column": "day", **options},
        )


def test_filter_uses_exact_text_and_excludes_nulls_before_grouping():
    silver = (
        {"day": "2026-05-01", "buyer_id": 7, "status": " Open "},
        {"day": "2026-05-01", "buyer_id": None, "status": " Open "},
        {"status": None},
        {"status": " open "},
        {"day": "2026-05-02", "status": "Open"},
    )
    assert prepare_stage2_daily_counts(
        _REGISTRY, _RELATION, silver, date_column="day", measures=(_ROWS, _BUYERS),
        filter_column="status", filter_value=" Open ",
    ) == (("2026-05-01", {"shipments": 2, "buyers": 1}),)


@pytest.mark.parametrize(("row", "reason"), [
    ({}, "filter_column_missing"),
    ({"status": 1}, "invalid_text_filter_value"),
    ({"status": "Open\x00"}, "invalid_text_filter_value"),
])
def test_filter_requires_present_text_or_null(row, reason):
    with pytest.raises(ValueError, match=f"^row 1: {reason}$"):
        prepare_stage2_daily_counts(
            _REGISTRY, _RELATION, [row], date_column="day", measures=(_ROWS,),
            filter_column="status", filter_value="Open",
        )


@pytest.mark.parametrize(("before", "midnight", "first_day", "second_day"), [
    ("2026-03-09T03:59:59.999Z", "2026-03-09T04:00:00Z", "2026-03-08", "2026-03-09"),
    ("2026-11-02T04:59:59.999Z", "2026-11-02T05:00:00Z", "2026-11-01", "2026-11-02"),
])
def test_counts_use_local_midnight_after_dst_transition(before, midnight, first_day, second_day):
    silver = (
        {"event_at": midnight, "buyer_id": 7},
        {"event_at": before, "buyer_id": 7},
        {"event_at": before, "buyer_id": None},
    )
    assert prepare_stage2_daily_counts(
        _REGISTRY, _RELATION, silver, date_column="event_at", measures=(_ROWS, _BUYERS), timezone="America/New_York",
    ) == (
        (first_day, {"shipments": 2, "buyers": 1}),
        (second_day, {"shipments": 1, "buyers": 1}),
    )
