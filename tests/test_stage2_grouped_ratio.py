from dataclasses import replace
from datetime import UTC, date, datetime
from decimal import Decimal, Inexact, localcontext

import pytest

from generalization.source_v2.stage2_daily_aggregate import DailyAggregateClarification
from generalization.source_v2.stage2_grouped_ratio import (
    GroupedDailyPlan,
    GroupedRatio,
    prepare_stage2_grouped_ratio,
    validate_stage2_grouped_plan,
)


_RELATION = ("learning archive", "content visits")
_COLUMNS = {
    "started_at": "timestamp with time zone",
    "started_on": "date",
    "finished_at": "timestamp(3) with time zone",
    "local_finish": "timestamp without time zone",
    "collection name": "character varying(40)",
    "edition": "integer",
    "reader": "bigint",
    "outcome": "text",
    "marker": "varchar",
    "score": "numeric(8,2)",
    "release": "date",
    "payload": "jsonb",
    "day": "text",
    "read_numerator": "text",
}
_REGISTRY = {_RELATION: _COLUMNS}
_READ = GroupedRatio("read", "outcome", "Read")
_SAVED = GroupedRatio("saved", "outcome", "Saved")
_FEATURED = GroupedRatio("featured", "marker", " 'featured' ")
_PLAN = GroupedDailyPlan(
    "started_at", "Asia/Seoul", ("collection name", "edition"), "reader", "finished_at",
    (_READ, _SAVED, _FEATURED),
)


def _row(**values):
    return {
        "started_at": "2026-11-01T15:00:00Z",
        "finished_at": "2026-11-03T19:00:00Z",
        "collection name": "Essays",
        "edition": 2,
        "reader": 11,
        "outcome": "Read",
        "marker": " 'featured' ",
        **values,
    }


def _prepare(rows, plan=_PLAN):
    return prepare_stage2_grouped_ratio(_REGISTRY, _RELATION, rows, plan=plan)


def test_grouped_counts_use_start_day_full_grain_and_shared_ended_denominator():
    rows = (
        _row(finished_at=datetime(2026, 11, 3, 19, tzinfo=UTC)),
        _row(reader=11, outcome="Saved", marker=None),
        _row(reader=None, outcome=None, marker="'featured'"),
        _row(reader=12, finished_at=None, outcome="Read"),
        _row(reader=13, outcome="read", marker=None),
        _row(reader=13, outcome="Read ", marker=None),
        _row(started_at="2026-11-01 14:59:59.999999+00", outcome="Saved", marker=None),
        _row(started_at=datetime(2026, 11, 1, 15, tzinfo=UTC), edition=10, outcome=None),
        _row(**{"collection name": "Poems"}, reader=None, finished_at=None),
        _row(**{"collection name": None}, edition=None, reader=11, finished_at=None),
    )
    result = _prepare(iter(rows))
    assert result == _prepare(reversed(rows))
    assert [(row["day"], row["collection name"], row["edition"]) for row in result] == [
        ("2026-11-01", "Essays", 2),
        ("2026-11-02", "Essays", 2),
        ("2026-11-02", "Essays", 10),
        ("2026-11-02", "Poems", 2),
        ("2026-11-02", None, None),
    ]
    assert result[1] == {
        "day": "2026-11-02", "collection name": "Essays", "edition": 2,
        "unique_users": 3, "ended_count": 5,
        "read": Decimal("0.200000"), "read_numerator": 1,
        "saved": Decimal("0.200000"), "saved_numerator": 1,
        "featured": Decimal("0.200000"), "featured_numerator": 1,
    }
    assert result[0]["saved"] == Decimal("1.000000")
    assert result[2]["read"].as_tuple() == Decimal("0.000000").as_tuple()
    assert [row["unique_users"] for row in result[-2:]] == [0, 1]
    for row in result[-2:]:
        assert row["ended_count"] == 0
        for name in ("read", "saved", "featured"):
            assert row[name] is None
            assert row[f"{name}_numerator"] == 0


def test_ratio_rounds_half_up_to_six_places_under_low_decimal_precision():
    plan = replace(_PLAN, ratios=(_READ, _SAVED))
    rows = [_row(outcome="Read")] + [_row(outcome="Saved")] * 2 + [_row(outcome=None)] * 125
    with localcontext() as context:
        context.prec = 2
        context.traps[Inexact] = True
        result, = _prepare(rows, plan)
    assert result["read"].as_tuple() == Decimal("0.007813").as_tuple()
    assert result["saved"].as_tuple() == Decimal("0.015625").as_tuple()
    assert result["read_numerator"] == 1
    assert result["saved_numerator"] == 2
    assert result["unique_users"] == 1
    assert result["ended_count"] == 128


def test_registered_scalar_groups_and_users_use_existing_equality_rules():
    plan = replace(
        _PLAN, day_column="started_on", timezone=None, group_columns=("release", "score", "edition"),
        distinct_column="score", ratios=(_READ,),
    )
    rows = [
        _row(started_on=date(2026, 11, 2), release=date(2026, 10, 1), score=Decimal("2.00")),
        _row(started_on="2026-11-02", release="2026-10-01", score=2, finished_at=None),
        _row(started_on="2026-11-02", release="2026-10-01", score=None, edition=None),
        _row(started_on="2026-11-02", release="2026-10-01", score=Decimal("-0.5")),
    ]
    assert validate_stage2_grouped_plan(_COLUMNS, plan) is None
    result = _prepare(rows, plan)
    assert [(row["release"], row["score"]) for row in result] == [
        ("2026-10-01", Decimal("-0.5")), ("2026-10-01", 2), ("2026-10-01", None),
    ]
    assert result[1]["unique_users"] == 1
    assert result[1]["ended_count"] == 1
    assert result[2]["unique_users"] == 0
    assert _prepare(iter(()), plan) == ()


@pytest.mark.parametrize("score", [1.0, Decimal("NaN"), Decimal("Infinity")])
def test_numeric_group_keys_must_be_exact_and_finite(score):
    plan = replace(_PLAN, group_columns=("score", "edition"))
    with pytest.raises(ValueError, match="row 1: invalid_distinct_value"):
        _prepare((_row(score=score),), plan)


@pytest.mark.parametrize("plan", [
    replace(_PLAN, group_columns=("edition",)),
    replace(_PLAN, group_columns=("edition", "edition")),
    replace(_PLAN, group_columns=("edition", "day")),
    replace(_PLAN, group_columns=("edition", "read_numerator")),
    replace(_PLAN, group_columns=("edition", "absent")),
    replace(_PLAN, group_columns=("edition", "payload")),
    replace(_PLAN, distinct_column="payload"),
    replace(_PLAN, distinct_column="absent"),
    replace(_PLAN, day_column="absent"),
    replace(_PLAN, timezone=None),
    replace(_PLAN, day_column="started_on"),
    replace(_PLAN, ended_column="absent"),
    replace(_PLAN, ended_column="started_on"),
    replace(_PLAN, ended_column="local_finish"),
    replace(_PLAN, ratios=()),
    replace(_PLAN, ratios=(_READ, _READ)),
    replace(_PLAN, ratios=(_READ, replace(_SAVED, name="read_numerator"))),
    replace(_PLAN, ratios=(replace(_SAVED, name="read_numerator"), _READ)),
    replace(_PLAN, ratios=(replace(_READ, name="unique_users"),)),
    replace(_PLAN, ratios=(replace(_READ, name="ended_count"),)),
    replace(_PLAN, ratios=(replace(_READ, name="edition"),)),
    replace(_PLAN, ratios=(replace(_READ, name="Uppercase"),)),
    replace(_PLAN, ratios=(replace(_READ, column="edition"),)),
    replace(_PLAN, ratios=(replace(_READ, column="absent"),)),
    replace(_PLAN, ratios=(replace(_READ, value="Read\x00"),)),
    replace(_PLAN, ratios=(replace(_READ, value=None),)),
    replace(_PLAN, ratios=(replace(_READ, value=1),)),
])
def test_plan_rejects_invalid_bindings_before_reading_rows(plan):
    def unreadable():
        pytest.fail("Silver rows were read before validating the plan")
        yield

    with pytest.raises(DailyAggregateClarification):
        validate_stage2_grouped_plan(_COLUMNS, plan)
    with pytest.raises(DailyAggregateClarification):
        _prepare(unreadable(), plan)


@pytest.mark.parametrize("column", (
    "started_at", "collection name", "edition", "reader", "finished_at", "outcome", "marker",
))
def test_every_selected_column_must_be_present_even_on_unfinished_rows(column):
    row = _row(finished_at=None)
    del row[column]
    with pytest.raises(ValueError, match="row 2: selected_column_missing"):
        _prepare((_row(), row))


@pytest.mark.parametrize(("column", "value", "reason"), [
    ("started_at", None, "selected_value_null"),
    ("started_at", datetime(2026, 11, 1), "invalid_offset_timestamp"),
    ("finished_at", "2026-11-01", "invalid_offset_timestamp"),
    ("finished_at", datetime(2026, 11, 1), "invalid_offset_timestamp"),
    ("finished_at", False, "invalid_offset_timestamp"),
    ("reader", True, "invalid_distinct_value"),
    ("edition", "2", "invalid_distinct_value"),
    ("collection name", ["Essays"], "invalid_distinct_value"),
    ("outcome", "Read\x00", "invalid_distinct_value"),
    ("marker", 4, "invalid_distinct_value"),
])
def test_invalid_projected_values_fail_with_the_row_number(column, value, reason):
    with pytest.raises(ValueError, match=f"row 2: {reason}"):
        _prepare((_row(), _row(**{column: value})))


def test_required_category_types_are_checked_on_unfinished_rows():
    with pytest.raises(ValueError, match="row 1: invalid_distinct_value"):
        _prepare((_row(finished_at=None, outcome=True),))


def test_unregistered_relation_and_invalid_silver_input():
    with pytest.raises(DailyAggregateClarification, match="registered_relation_required"):
        prepare_stage2_grouped_ratio({}, _RELATION, (), plan=_PLAN)
    with pytest.raises(ValueError, match="silver_rows_iterable_required"):
        _prepare(_row())
    with pytest.raises(ValueError, match="row 1: silver_row_mapping_required"):
        _prepare((None,))
