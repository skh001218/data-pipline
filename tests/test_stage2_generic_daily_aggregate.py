from collections import defaultdict
from datetime import date, datetime, timezone
from decimal import Decimal, Inexact, localcontext

import duckdb
import pytest

from generalization.source_v2.stage2_daily_aggregate import (
    DailyAggregateClarification,
    prepare_stage2_daily_aggregate,
)


_SHIPMENTS = ("logistics", "Shipments")
_CREDITS = ("billing archive", "credits.2026")
_REGISTRY = {
    _SHIPMENTS: {
        "posted_on": "date", "arrived_on": "date", "units": "bigint", "boxes": "integer",
        "event_at": "timestamp with time zone", "legacy_day": "text", "forecast": "double precision",
    },
    _CREDITS: {"credit date": "date", 'amount "net"': "numeric(38,10)", "adjustment": "numeric"},
}


def test_integer_sum_matches_independent_sql_and_uses_selected_columns():
    silver = (
        {"posted_on": "2026-05-03", "arrived_on": "2026-05-01", "units": -3, "boxes": 4},
        {"posted_on": "2026-05-01", "arrived_on": "2026-05-03", "units": 2**63 - 1, "boxes": 6},
        {"posted_on": "2026-05-01", "arrived_on": "2026-05-01", "units": 2**63 - 1, "boxes": 5},
        {"posted_on": "2026-05-03", "arrived_on": "2026-05-03", "units": 3, "boxes": 0},
    )
    params = [value for row in silver for value in row.values()]
    with duckdb.connect(":memory:") as db:
        posted = db.execute("""
            WITH shipments(posted_on, arrived_on, units, boxes) AS (
                VALUES (?::DATE, ?, ?::BIGINT, ?), (?, ?, ?, ?), (?, ?, ?, ?), (?, ?, ?, ?)
            )
            SELECT posted_on, SUM(units) FROM shipments GROUP BY posted_on ORDER BY posted_on
        """, params).fetchall()
        arrivals = db.execute("""
            WITH shipments(posted_on, arrived_on, units, boxes) AS (
                VALUES (?, ?::DATE, ?, ?::INTEGER), (?, ?, ?, ?), (?, ?, ?, ?), (?, ?, ?, ?)
            )
            SELECT arrived_on, SUM(boxes) FROM shipments GROUP BY arrived_on ORDER BY arrived_on
        """, params).fetchall()

    units = prepare_stage2_daily_aggregate(
        _REGISTRY, _SHIPMENTS, iter(silver), date_column="posted_on", measure_column="units",
    )
    boxes = prepare_stage2_daily_aggregate(
        _REGISTRY, _SHIPMENTS, reversed(silver), date_column="arrived_on", measure_column="boxes",
    )
    assert units.rows == tuple((day.isoformat(), total) for day, total in posted)
    assert boxes.rows == tuple((day.isoformat(), total) for day, total in arrivals)
    assert units.rows == (("2026-05-01", 2**64 - 2), ("2026-05-03", 0))
    assert boxes.rows == (("2026-05-01", 9), ("2026-05-03", 6))
    assert all(type(total) is int for _, total in units.rows + boxes.rows)
    assert (units.relation, units.date_column, units.measure_column) == (_SHIPMENTS, "posted_on", "units")
    assert units.status == "ready_offline"
    assert units.publication_allowed is False


def test_decimal_sum_matches_independent_sql_under_low_decimal_precision():
    day = date(2024, 2, 29)
    large = Decimal("1234567890123456789012345.1234567890")
    silver = (
        {"credit date": "2024-03-01", 'amount "net"': 4, "adjustment": None},
        {"credit date": day, 'amount "net"': large},
        {"credit date": day, 'amount "net"': Decimal("0.0000000001")},
        {"credit date": day, 'amount "net"': large.copy_negate()},
    )
    params = [str(value) for row in silver for value in (row["credit date"], row['amount "net"'])]
    with duckdb.connect(":memory:") as db:
        sql_rows = db.execute('''
            WITH credits("credit date", "amount ""net""") AS (
                VALUES (?::DATE, ?::DECIMAL(38,10)), (?::DATE, ?::DECIMAL(38,10)),
                       (?::DATE, ?::DECIMAL(38,10)), (?::DATE, ?::DECIMAL(38,10))
            )
            SELECT "credit date", SUM("amount ""net""") FROM credits
            GROUP BY "credit date" ORDER BY "credit date"
        ''', params).fetchall()
    with localcontext() as context:
        context.prec = 2
        context.Emax = 9
        context.Emin = -9
        context.traps[Inexact] = True
        candidate = prepare_stage2_daily_aggregate(
            _REGISTRY, _CREDITS, silver, date_column="credit date", measure_column='amount "net"',
        )
        reversed_candidate = prepare_stage2_daily_aggregate(
            _REGISTRY, _CREDITS, reversed(silver), date_column="credit date", measure_column='amount "net"',
        )
    assert candidate == reversed_candidate
    assert candidate.rows == tuple((day.isoformat(), total) for day, total in sql_rows)
    assert all(type(total) is Decimal for _, total in candidate.rows)
    assert candidate.rows[0][1].as_tuple() == Decimal("0.0000000001").as_tuple()


def test_numeric_preserves_wide_precision_and_finest_observed_scale():
    silver = (
        {"credit date": "2026-01-01", "adjustment": Decimal("9E+50")},
        {"credit date": "2026-01-01", "adjustment": Decimal("0.001000")},
        {"credit date": "2026-01-02", "adjustment": Decimal("0.00")},
        {"credit date": "2026-01-02", "adjustment": Decimal("1.2")},
    )
    result = prepare_stage2_daily_aggregate(
        _REGISTRY, _CREDITS, silver, date_column="credit date", measure_column="adjustment",
    )
    expected = Decimal("9" + "0" * 50 + ".001000")
    assert result.rows[0][1].as_tuple() == expected.as_tuple()
    assert result.rows[1][1].as_tuple() == Decimal("1.20").as_tuple()


@pytest.mark.parametrize(("relation", "day", "measure", "reason"), [
    (("other_schema", "Shipments"), "posted_on", "units", "registered_relation_required"),
    (_SHIPMENTS, "credit date", "units", "registered_postgres_date_required"),
    (_SHIPMENTS, "event_at", "units", "registered_postgres_date_required"),
    (_SHIPMENTS, "legacy_day", "units", "registered_postgres_date_required"),
    (_SHIPMENTS, None, "units", "registered_postgres_date_required"),
    (_SHIPMENTS, "posted_on", "forecast", "registered_exact_sum_measure_required"),
    (_SHIPMENTS, "posted_on", "amount", "registered_exact_sum_measure_required"),
    (_SHIPMENTS, "posted_on", "SUM(units)", "registered_exact_sum_measure_required"),
    (_SHIPMENTS, "posted_on", None, "registered_exact_sum_measure_required"),
])
def test_unresolved_registered_bindings_request_clarification_before_reading(relation, day, measure, reason):
    def unreadable():
        pytest.fail("Silver rows were read before resolving the typed binding")
        yield

    with pytest.raises(DailyAggregateClarification, match=f"^{reason}$"):
        prepare_stage2_daily_aggregate(_REGISTRY, relation, unreadable(), date_column=day, measure_column=measure)


@pytest.mark.parametrize("value", [
    "", "20260101", "2026-1-01", "2026-W01-1", "2026-02-29", "2026-01-01 ",
    "2026-01-01T00:00:00Z", datetime(2026, 1, 1, tzinfo=timezone.utc), datetime(2026, 1, 1), 20260101,
])
def test_invalid_iso_dates_are_rejected(value):
    with pytest.raises(ValueError, match="^row 1: invalid_iso_date$"):
        prepare_stage2_daily_aggregate(
            _REGISTRY, _SHIPMENTS, [{"posted_on": value, "units": 1}],
            date_column="posted_on", measure_column="units",
        )


@pytest.mark.parametrize("value", [
    True, 1.0, float("nan"), "1.25", "", Decimal("NaN"), Decimal("sNaN"), Decimal("Infinity"),
    Decimal("-Infinity"),
])
def test_numeric_rejects_inexact_nonfinite_or_untyped_values(value):
    with pytest.raises(ValueError, match="^row 1: invalid_exact_sum_value$"):
        prepare_stage2_daily_aggregate(
            _REGISTRY, _CREDITS, [{"credit date": "2026-01-01", "adjustment": value}],
            date_column="credit date", measure_column="adjustment",
        )


def test_integer_columns_require_integer_values():
    with pytest.raises(ValueError, match="^row 1: invalid_exact_sum_value$"):
        prepare_stage2_daily_aggregate(
            _REGISTRY, _SHIPMENTS, [{"posted_on": "2026-01-01", "units": Decimal("1")}],
            date_column="posted_on", measure_column="units",
        )


@pytest.mark.parametrize(("row", "reason"), [
    ({"posted_on": None, "units": 1}, "selected_value_null"),
    ({"posted_on": "2026-01-01", "units": None}, "selected_value_null"),
    ({"units": 1}, "selected_column_missing"),
    (defaultdict(lambda: 0, {"posted_on": "2026-01-01"}), "selected_column_missing"),
    (None, "silver_row_mapping_required"),
])
def test_bad_silver_row_fails_the_entire_candidate(row, reason):
    with pytest.raises(ValueError, match=f"^row 2: {reason}$"):
        prepare_stage2_daily_aggregate(
            _REGISTRY, _SHIPMENTS, [{"posted_on": "2026-01-01", "units": 8}, row],
            date_column="posted_on", measure_column="units",
        )


def test_empty_verified_rows_are_valid_but_missing_or_malformed_input_is_rejected():
    options = {"date_column": "posted_on", "measure_column": "units"}
    candidate = prepare_stage2_daily_aggregate(_REGISTRY, _SHIPMENTS, iter(()), **options)
    assert candidate.rows == ()
    for invalid in (None, "", {}):
        with pytest.raises(ValueError, match="^silver_rows_iterable_required$"):
            prepare_stage2_daily_aggregate(_REGISTRY, _SHIPMENTS, invalid, **options)
