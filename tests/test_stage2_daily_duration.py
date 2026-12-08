from dataclasses import FrozenInstanceError, replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, Inexact, localcontext
from zoneinfo import ZoneInfo

import pytest

from generalization.source_v2.stage2_daily_aggregate import DailyAggregateClarification
from generalization.source_v2.stage2_daily_duration import (
    DailyDurationPlan,
    DurationMeasure,
    prepare_stage2_daily_duration,
    validate_stage2_duration_plan,
)


_RELATION = ("event archive", "plays.2026")
_COLUMNS = {
    "logged_at": "timestamp with time zone",
    "logged_on": "date",
    "started_at": "timestamp(6) with time zone",
    "ended at": "timestamp with time zone",
    "device type": "character varying(30)",
    "season": "integer",
    "player": "numeric(12,2)",
    "release": "date",
    "naive_at": "timestamp without time zone",
    "payload": "jsonb",
    "day": "text",
    "unique_users": "bigint",
    "play_count": "integer",
}
_MEASURE = DurationMeasure("avg_play_seconds", "started_at", "ended at", "seconds")
_PLAN = DailyDurationPlan("logged_at", "Asia/Seoul", ("device type", "season"), "player", _MEASURE)
_DATE_PLAN = replace(_PLAN, day_column="logged_on", timezone=None, group_columns=())


def _row(**values):
    return {
        "logged_at": "2026-05-01T15:00:00Z",
        "logged_on": date(2026, 5, 2),
        "started_at": "2026-05-06 00:00:00+00",
        "ended at": "2026-05-06T01:00:00+01:00",
        "device type": "web",
        "season": 2,
        "player": 1,
        **values,
    }


def _prepare(rows, plan=_PLAN):
    return prepare_stage2_daily_duration({_RELATION: _COLUMNS}, _RELATION, rows, plan=plan)


def test_all_rows_count_and_observed_groups_sort_with_nulls_last():
    rows = (
        _row(**{"device type": None, "ended at": None}, season=None),
        _row(logged_at="2026-05-01T14:59:59.999999Z", **{"ended at": "2026-05-06T00:00:03Z"}),
        _row(**{"ended at": "2026-05-06T00:00:04Z"}),
        _row(player=Decimal("1.00"), **{"ended at": "2026-05-06T00:00:02Z"}),
        _row(player=2, started_at=None),
        _row(player=3, **{"ended at": None}),
        _row(player=None, **{"ended at": "2026-05-05T23:59:59Z"}),
        _row(player=None, season=10),
        _row(season=None, **{"ended at": None}),
        _row(**{"device type": "mobile", "ended at": None}, player=None),
    )
    result = _prepare(iter(rows))
    assert result == _prepare(reversed(rows))
    assert [tuple(row.values()) for row in result] == [
        ("2026-05-01", "web", 2, 1, 1, Decimal("3.000000")),
        ("2026-05-02", "mobile", 2, 0, 1, None),
        ("2026-05-02", "web", 2, 3, 5, Decimal("1.666667")),
        ("2026-05-02", "web", 10, 0, 1, Decimal("0.000000")),
        ("2026-05-02", "web", None, 1, 1, None),
        ("2026-05-02", None, None, 1, 1, None),
    ]
    assert tuple(result[0]) == ("day", "device type", "season", "unique_users", "play_count", "avg_play_seconds")


@pytest.mark.parametrize(("unit", "microseconds"), [("seconds", 1), ("minutes", 60), ("hours", 3600)])
@pytest.mark.parametrize("sign", [1, -1])
def test_rounds_signed_half_up_in_each_supported_unit(unit, microseconds, sign):
    plan = replace(_DATE_PLAN, duration=replace(_MEASURE, name="elapsed", unit=unit))
    start = datetime(2026, 5, 6, tzinfo=UTC)
    end = start + timedelta(microseconds=sign * microseconds)
    rows = (
        _row(started_at=start, **{"ended at": end}),
        _row(logged_on="2026-05-02", started_at=start, **{"ended at": start}),
        _row(started_at=None, **{"ended at": None}, player=2),
    )
    with localcontext() as context:
        context.prec = 1
        context.traps[Inexact] = True
        result, = _prepare(rows, plan)
    expected = Decimal("0.000001" if sign > 0 else "-0.000001")
    assert result == {"day": "2026-05-02", "unique_users": 2, "play_count": 3, "elapsed": expected}
    assert result["elapsed"].as_tuple() == expected.as_tuple()


@pytest.mark.parametrize("sign", [1, -1])
def test_rounding_uses_the_average_of_exact_durations_and_normalizes_zero(sign):
    plan = replace(_DATE_PLAN, duration=replace(_MEASURE, name="avg_minutes", unit="minutes"))
    start = datetime(2026, 5, 6, tzinfo=UTC)
    rows = tuple(
        _row(started_at=start, **{"ended at": start + timedelta(microseconds=sign * microseconds)})
        for microseconds in (29, 30)
    )
    result, = _prepare(rows, plan)
    assert result["avg_minutes"].as_tuple() == Decimal("0.000000").as_tuple()


def test_bucket_uses_its_own_timestamp_when_endpoints_span_other_days():
    plan = replace(_PLAN, group_columns=(), duration=replace(_MEASURE, name="avg_hours", unit="hours"))
    rows = (_row(
        logged_at="2026-05-01T15:00:00Z",
        started_at="2026-05-06T23:00:00+09:00",
        **{"ended at": "2026-05-08T00:00:00+09:00"},
    ),)
    result, = _prepare(rows, plan)
    assert result == {"day": "2026-05-02", "unique_users": 1, "play_count": 1, "avg_hours": Decimal("25.000000")}


@pytest.mark.parametrize(("start", "end", "expected"), [
    ((2026, 3, 8, 1, 30, 0), (2026, 3, 8, 3, 30, 0), Decimal("3600.000001")),
    ((2026, 11, 1, 1, 30, 0), (2026, 11, 1, 1, 30, 1), Decimal("3600.000001")),
])
def test_same_zone_datetimes_use_elapsed_time_across_dst(start, end, expected):
    zone = ZoneInfo("America/New_York")
    start_at = datetime(*start[:5], tzinfo=zone, fold=start[5])
    end_at = datetime(*end[:5], microsecond=1, tzinfo=zone, fold=end[5])
    result, = _prepare((_row(started_at=start_at, **{"ended at": end_at}),), _DATE_PLAN)
    assert result["avg_play_seconds"].as_tuple() == expected.as_tuple()


def test_preserves_microseconds_after_cancelling_centuries_of_elapsed_time():
    early = "1000-01-01T00:00:00Z"
    late = "9000-01-01T00:00:00Z"
    rows = (
        _row(started_at=early, **{"ended at": "9000-01-01T00:00:00.000003Z"}),
        _row(started_at=late, **{"ended at": early}),
    )
    result, = _prepare(rows, _DATE_PLAN)
    assert result["avg_play_seconds"].as_tuple() == Decimal("0.000002").as_tuple()


def test_single_date_group_and_same_day_and_start_binding():
    plan = replace(_PLAN, day_column="started_at", timezone="UTC", group_columns=("release",))
    rows = (_row(release=date(2026, 2, 1)), _row(release="2026-02-01"), _row(release=None))
    assert validate_stage2_duration_plan(_COLUMNS, plan) is None
    assert _prepare(iter(()), plan) == ()
    assert _prepare(rows, plan) == (
        {"day": "2026-05-06", "release": "2026-02-01", "unique_users": 1,
         "play_count": 2, "avg_play_seconds": Decimal("0.000000")},
        {"day": "2026-05-06", "release": None, "unique_users": 1,
         "play_count": 1, "avg_play_seconds": Decimal("0.000000")},
    )
    with pytest.raises(FrozenInstanceError):
        plan.distinct_column = "season"
    with pytest.raises(FrozenInstanceError):
        plan.duration.unit = "hours"


@pytest.mark.parametrize("plan", [
    None,
    replace(_PLAN, day_column="absent"),
    replace(_PLAN, timezone=None),
    replace(_PLAN, timezone="+09:00"),
    replace(_PLAN, day_column="logged_on"),
    replace(_PLAN, group_columns=["season"]),
    replace(_PLAN, group_columns=("season", "season")),
    replace(_PLAN, group_columns=("day",)),
    replace(_PLAN, group_columns=("unique_users",)),
    replace(_PLAN, group_columns=("play_count",)),
    replace(_PLAN, group_columns=("payload",)),
    replace(_PLAN, distinct_column="absent"),
    replace(_PLAN, distinct_column="payload"),
    replace(_PLAN, duration=None),
    replace(_PLAN, duration=replace(_MEASURE, start_column="naive_at")),
    replace(_PLAN, duration=replace(_MEASURE, end_column="logged_on")),
    replace(_PLAN, duration=replace(_MEASURE, end_column="absent")),
    replace(_PLAN, duration=replace(_MEASURE, unit="milliseconds")),
    replace(_PLAN, duration=replace(_MEASURE, unit=[])),
    *(replace(_PLAN, duration=replace(_MEASURE, name=name))
      for name in ("day", "unique_users", "play_count", "season", "Avg", "x" * 64)),
])
def test_invalid_metadata_is_rejected_before_consuming_silver(plan):
    def unreadable():
        pytest.fail("Silver rows were read before validating the plan")
        yield

    with pytest.raises(DailyAggregateClarification):
        validate_stage2_duration_plan(_COLUMNS, plan)
    with pytest.raises(DailyAggregateClarification):
        _prepare(unreadable(), plan)


@pytest.mark.parametrize("column", ["logged_at", "device type", "season", "player", "started_at", "ended at"])
def test_selected_columns_must_be_present_even_for_rows_without_duration(column):
    row = _row(started_at=None, **{"ended at": None})
    del row[column]
    with pytest.raises(ValueError, match="^row 2: selected_column_missing$"):
        _prepare((_row(), row))


@pytest.mark.parametrize(("values", "reason"), [
    ({"logged_at": None}, "selected_value_null"),
    ({"logged_at": "2026-05-02"}, "invalid_offset_timestamp"),
    ({"started_at": datetime(2026, 5, 2), "ended at": None}, "invalid_offset_timestamp"),
    ({"started_at": None, "ended at": "2026-05-01T00:00:00.1234567Z"}, "invalid_offset_timestamp"),
    ({"player": Decimal("NaN"), "ended at": None}, "invalid_distinct_value"),
    ({"device type": "web\x00"}, "invalid_distinct_value"),
    ({"season": True}, "invalid_distinct_value"),
])
def test_invalid_projected_values_fail_with_row_number(values, reason):
    with pytest.raises(ValueError, match=f"^row 2: {reason}$"):
        _prepare((_row(), _row(**values)))


def test_invalid_relation_or_silver_input():
    with pytest.raises(DailyAggregateClarification, match="registered_relation_required"):
        prepare_stage2_daily_duration({}, _RELATION, (), plan=_PLAN)
    with pytest.raises(ValueError, match="silver_rows_iterable_required"):
        _prepare(_row())
    with pytest.raises(ValueError, match="row 1: silver_row_mapping_required"):
        _prepare((None,))
