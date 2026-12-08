from dataclasses import FrozenInstanceError, replace
from datetime import datetime
from decimal import Decimal, Inexact, localcontext
from zoneinfo import ZoneInfo

import pytest

from generalization.source_v2.stage2_cohort_retention import (
    RetentionPlan,
    prepare_cohort_retention,
    resolve_retention_cutoff,
    validate_retention_plan,
)


COHORT = "lab.accounts"
ACTIVITY = "lab.plays"
COLUMNS = {
    COHORT: {"account": "bigint", "signed_up": "timestamp with time zone"},
    ACTIVITY: {"play": "text", "owner": "integer", "played": "timestamp(6) with time zone"},
}
PRIMARY_KEYS = {COHORT: "account", ACTIVITY: "play"}
EDGES = frozenset({(ACTIVITY, "owner", COHORT, "account")})
PLAN = RetentionPlan(COHORT, "account", "signed_up", ACTIVITY, "owner", "played", "Asia/Seoul")


def _prepare(signups, plays, cutoff, plan=PLAN):
    rows = {
        COHORT: ({"account": account, "signed_up": signed_up} for account, signed_up in signups),
        ACTIVITY: ({"play": play, "owner": owner, "played": played} for play, owner, played in plays),
    }
    return prepare_cohort_retention(COLUMNS, PRIMARY_KEYS, EDGES, plan, rows, cutoff=cutoff)


def _result(day, elapsed, signups, returning, retention):
    return {
        "signup_day": day,
        "elapsed_days": elapsed,
        "signup_count": signups,
        "returning_count": returning,
        "retention": Decimal(retention),
    }


def test_frozen_plan_and_join_projection():
    assert PLAN.offsets == (1, 7)
    assert validate_retention_plan(COLUMNS, PRIMARY_KEYS, EDGES, PLAN) == {
        COHORT: ("account", "signed_up"), ACTIVITY: ("play", "owner", "played"),
    }
    with pytest.raises(FrozenInstanceError):
        PLAN.timezone = "UTC"


def test_foreign_key_can_also_be_the_activity_primary_key():
    assert validate_retention_plan(COLUMNS, {**PRIMARY_KEYS, ACTIVITY: "owner"}, EDGES, PLAN)[ACTIVITY] == (
        "owner", "played",
    )


@pytest.mark.parametrize("changes", [
    {"cohort_key": "signed_up"}, {"activity_key": "play"}, {"activity_relation": COHORT},
    {"cohort_timestamp": "missing"}, {"activity_timestamp": "play"},
    {"timezone": None}, {"timezone": "localtime"}, {"timezone": "Invalid/Zone"},
])
def test_invalid_plan_bindings(changes):
    with pytest.raises(ValueError):
        validate_retention_plan(COLUMNS, PRIMARY_KEYS, EDGES, replace(PLAN, **changes))


@pytest.mark.parametrize("keys", [
    {ACTIVITY: "play"}, {COHORT: "account"}, {**PRIMARY_KEYS, ACTIVITY: "missing"},
    {**PRIMARY_KEYS, ACTIVITY: "played"},
])
def test_both_primary_keys_are_required_and_typed(keys):
    with pytest.raises(ValueError):
        validate_retention_plan(COLUMNS, keys, EDGES, PLAN)


def test_fk_edge_is_directional_and_timestamp_types_are_allowlisted():
    with pytest.raises(ValueError, match="unregistered_foreign_key_edge"):
        validate_retention_plan(COLUMNS, PRIMARY_KEYS, frozenset({(COHORT, "account", ACTIVITY, "owner")}), PLAN)
    for relation, timestamp in ((COHORT, "signed_up"), (ACTIVITY, "played")):
        columns = {**COLUMNS, relation: {**COLUMNS[relation], timestamp: "timestamp without time zone"}}
        with pytest.raises(ValueError, match="timestamp_with_time_zone_required"):
            validate_retention_plan(columns, PRIMARY_KEYS, EDGES, PLAN)
    columns = {**COLUMNS, ACTIVITY: {**COLUMNS[ACTIVITY], "owner": "text"}}
    with pytest.raises(ValueError, match="incompatible_foreign_key_type"):
        validate_retention_plan(columns, PRIMARY_KEYS, EDGES, PLAN)


@pytest.mark.parametrize("offsets", [(), [1, 7], (True,), (1.0,), (0,), (-1,), (3661,), (7, 7), tuple(range(1, 34))])
def test_offsets_are_a_bounded_tuple_of_unique_positive_integers(offsets):
    with pytest.raises(ValueError, match="invalid_retention_offsets"):
        validate_retention_plan(COLUMNS, PRIMARY_KEYS, EDGES, replace(PLAN, offsets=offsets))


def test_offset_bounds_are_inclusive_and_date_arithmetic_handles_near_max_date():
    assert validate_retention_plan(
        COLUMNS, PRIMARY_KEYS, EDGES, replace(PLAN, offsets=(*range(1, 32), 3660)),
    )
    assert _prepare(
        [(1, "9999-12-30T00:00:00Z")], [], "9999-12-31T00:00:00Z",
        replace(PLAN, offsets=(3660, 1), timezone="UTC"),
    ) == (_result("9999-12-30", 1, 1, 0, "0.000000"),)


def test_cutoff_normalizes_utc_and_accepts_a_later_explicit_override():
    assert resolve_retention_cutoff(None, None) is None
    assert resolve_retention_cutoff("2026-12-08T20:00:00+09:00", None) == "2026-12-08T11:00:00+00:00"
    assert resolve_retention_cutoff(None, "2026-12-08T12:35:00.001Z") == "2026-12-08T12:35:00.001000+00:00"
    assert resolve_retention_cutoff("2026-12-08T20:00:00+09:00", "2026-12-08T21:35+09:00") == (
        "2026-12-08T12:35:00+00:00"
    )


@pytest.mark.parametrize("value", [
    "2026-12-08", "2026-12-08T21:35:00", "2026-02-30T21:35:00Z",
    "2026-12-08T21:35:00+09:99", "nonsense", "", 123, datetime(2026, 12, 8),
])
def test_malformed_cutoff_inputs_are_rejected(value):
    for observed, override in ((value, None), (None, value), (value, "2026-12-08T21:35Z")):
        with pytest.raises(ValueError, match="invalid_retention_cutoff"):
            resolve_retention_cutoff(observed, override)
    with pytest.raises(ValueError, match="invalid_retention_cutoff"):
        _prepare([], [], value)


def test_exact_local_dates_include_cutoff_instant_and_count_unique_returners():
    signups = [
        (10, "2026-12-07T23:00:00+09:00"),
        (1, "2026-12-01T14:59:00Z"),
        (2, "2026-12-01T15:15:00+09:00"),
        (3, "2026-12-01T14:00:00Z"),  # No activity.
        (11, "2026-12-08T00:00:00+09:00"),  # No elapsed day available.
        (12, "2026-12-08T22:00:00+09:00"),
    ]
    plays = [
        ("same-day", 1, "2026-12-01T14:59:10Z"),
        ("day-1", 1, "2026-12-01T15:00:00Z"),  # One minute later, on the next Seoul date.
        ("day-1-again", 1, "2026-12-02T19:00:00+09:00"),
        ("day-2", 2, "2026-12-03T00:00:00+09:00"),
        ("day-7", 1, "2026-12-08T12:35:00Z"),
        ("day-7-future", 2, "2026-12-08T21:35:00.000001+09:00"),
        ("day-7-null", 2, None),
        ("recent-return", 10, "2026-12-08T00:05:00+09:00"),
    ]
    with localcontext() as context:
        context.prec = 2
        context.traps[Inexact] = True
        result = _prepare(signups, plays, "2026-12-08T21:35+09:00", replace(PLAN, offsets=(7, 1)))
    assert result == (
        _result("2026-12-01", 1, 3, 1, "0.333333"),
        _result("2026-12-01", 7, 3, 1, "0.333333"),
        _result("2026-12-07", 1, 1, 1, "1.000000"),
    )
    assert all(row["retention"].as_tuple().exponent == -6 for row in result)


def test_dst_fold_uses_the_activity_instant_and_local_calendar_day():
    zone = ZoneInfo("America/New_York")
    result = _prepare(
        [(1, datetime(2026, 10, 31, 23, 30, tzinfo=zone)), (2, "2026-11-01T03:45:00Z")],
        [
            ("first-0130", 1, datetime(2026, 11, 1, 1, 30, tzinfo=zone, fold=0)),
            ("second-0130", 2, datetime(2026, 11, 1, 1, 30, tzinfo=zone, fold=1)),
        ],
        "2026-11-01T01:45:00-04:00",
        replace(PLAN, timezone=zone.key),
    )
    assert result == (_result("2026-10-31", 1, 2, 1, "0.500000"),)


def test_null_and_no_activity_cohorts_and_empty_eligible_range():
    signups = [(1, "2026-12-01T00:00:00Z"), (2, None), (3, "2026-12-09T00:00:00Z")]
    plays = [("null-cohort", 2, "2026-12-02T00:00:00Z"), ("null-time", 1, None)]
    expected = (_result("2026-12-01", 1, 1, 0, "0.000000"), _result("2026-12-01", 7, 1, 0, "0.000000"))
    assert _prepare(signups, plays, "2026-12-08T00:00Z") == expected
    assert _prepare(signups, [], "2026-12-08T00:00Z") == expected
    assert _prepare(signups, plays, "2026-12-01T23:59:59+09:00") == ()
    assert _prepare(signups, plays, None) == ()
    assert _prepare([], [], "2026-12-08T00:00Z") == ()


@pytest.mark.parametrize(("signups", "plays", "error"), [
    ([(1, None), (1, None)], [], "duplicate_primary_key"),
    ([(True, None)], [], "invalid_key_value"),
    ([(None, None)], [], "null_key"),
    ([(1, "2026-12-01")], [], "invalid_offset_timestamp"),
    ([(1, None)], [("a", 1, None), ("a", 1, None)], "duplicate_primary_key"),
    ([(1, None)], [("a", 2, None)], "orphan_foreign_key"),
    ([(1, None)], [("a", None, None)], "null_key"),
    ([(1, None)], [("a", "1", None)], "invalid_key_value"),
    ([(1, None)], [(1, 1, None)], "invalid_key_value"),
    ([(1, None)], [("a", 1, datetime(2026, 12, 1))], "invalid_offset_timestamp"),
])
def test_invalid_rows_fail_even_without_a_cutoff(signups, plays, error):
    with pytest.raises(ValueError, match=error):
        _prepare(signups, plays, None)


@pytest.mark.parametrize(("rows", "error"), [
    ({COHORT: []}, "projected_relation_rows_required"),
    ({COHORT: [], ACTIVITY: [], "extra": []}, "projected_relation_rows_required"),
    ({COHORT: {}, ACTIVITY: []}, "relation_rows_iterable_required"),
    ({COHORT: [None], ACTIVITY: []}, "row_mapping_required"),
    ({COHORT: [{"account": 1}], ACTIVITY: []}, "selected_column_missing"),
    ({COHORT: [{"account": 1, "signed_up": None}], ACTIVITY: [{"play": "a", "owner": 1}]},
     "selected_column_missing"),
])
def test_row_inputs_require_projected_relations_and_columns(rows, error):
    with pytest.raises(ValueError, match=error):
        prepare_cohort_retention(COLUMNS, PRIMARY_KEYS, EDGES, PLAN, rows, cutoff=None)
