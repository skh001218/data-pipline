"""Verify explicit cumulative refresh without resetting at UTC month boundaries."""
from datetime import date, datetime

import pytest

from generalization.cli import _load
from generalization.source_v2 import local_day_comparison as local
from generalization.source_v2.daily_aggregate_candidate import prepare_daily_aggregate
from generalization.source_v2.event_refresh_periods import DirectEventChange, plan_synthetic_event_refresh_periods
from test_elp_mart_plan_daily_generation import SYNTHETIC

_START, _END = date(2026, 1, 30), date(2026, 2, 2)


def _plan(*, missing=False, outside_only=False):
    # Keep verified changes before and after the explicit period in the base plan.
    changes = (
        DirectEventChange("before", "deleted", datetime.fromisoformat("2026-01-29T00:00:00Z"), None),
        DirectEventChange("after", "added", None, datetime.fromisoformat("2026-02-03T00:00:00Z")),
    )
    if not outside_only:
        changes += (DirectEventChange("moved", "modified", datetime.fromisoformat("2026-01-31T00:00:00Z"),
                                      None if missing else datetime.fromisoformat("2026-02-01T00:00:00Z")),)
    return plan_synthetic_event_refresh_periods(
        (("moved", "p", 1), ("after", "p", 2)), (), changes=changes,
        confirmed_event_times=(), changed_product_keys=(), key_verified=True,
    )


def _daily(*, gap=False):
    # Neighboring events cannot contribute; an observed zero is not a missing day.
    events = (
        ("before", "2026-01-29T23:59:59Z", 1000), ("a", "2026-01-30T00:00:00Z", 10),
        ("zero", "2026-01-31T00:00:00Z", 0), ("b", "2026-02-01T00:00:00Z", 7),
        ("c", "2026-02-02T23:59:59Z", -2), ("after", "2026-02-03T00:00:00Z", 2000),
    )
    daily = prepare_daily_aggregate(_load(SYNTHETIC), "daily_event_totals",
                                    tuple(row for row in events if not gap or row[0] != "zero"))
    assert daily.status == "ready_offline"
    return daily


def test_affected_prefixes_cross_month_without_reset_or_duplicate_calls(monkeypatch):
    calls = []
    summarize = local.summarize_synthetic_cumulative_sum

    def checked(daily, *, start_utc, as_of_utc):
        calls.append((start_utc, as_of_utc))
        return summarize(daily, start_utc=start_utc, as_of_utc=as_of_utc)

    monkeypatch.setattr(local, "summarize_synthetic_cumulative_sum", checked)
    rows = local.refresh_synthetic_cumulative_sum(_plan(), _daily(), start_utc=_START, end_utc=_END,
                                                  window_dependency="cumulative_sum")
    assert rows is not None
    days = (date(2026, 1, 31), date(2026, 2, 1), _END)
    assert tuple(row.as_of_utc for row in rows) == days
    assert calls == [(_START, day) for day in days]
    assert tuple(row.complete_totals for row in rows) == ((2, 10), (3, 17), (4, 15))
    assert all(not row.publication_allowed for row in rows)
    print(f"targets and complete={tuple((str(row.as_of_utc), row.complete_totals) for row in rows)}")


def test_missing_zero_day_withholds_complete_totals_across_month_boundary():
    rows = local.refresh_synthetic_cumulative_sum(_plan(), _daily(gap=True), start_utc=_START, end_utc=_END,
                                                  window_dependency="cumulative_sum")
    assert rows is not None and len(rows) == 3
    assert all(row.complete_totals is None and row.partial_period and row.missing_day_count == 1 for row in rows)
    assert tuple(row.observed_totals for row in rows) == ((1, 10), (2, 17), (3, 15))
    print(f"gap: final observed={rows[-1].observed_totals}; complete={rows[-1].complete_totals}; missing={rows[-1].missing_day_count}")


def test_unselected_failed_or_invalid_scope_does_not_reach_calculator(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("non-executable scope reached the cumulative calculator")

    monkeypatch.setattr(local, "summarize_synthetic_cumulative_sum", forbidden)
    daily = _daily()
    assert local.refresh_synthetic_cumulative_sum(_plan(), daily, start_utc=_START, end_utc=_END) is None
    assert local.refresh_synthetic_cumulative_sum(_plan(missing=True), daily, start_utc=_START, end_utc=_END,
                                                  window_dependency="cumulative_sum") is None
    assert local.refresh_synthetic_cumulative_sum(_plan(outside_only=True), daily, start_utc=_START, end_utc=_END,
                                                  window_dependency="cumulative_sum") == ()
    with pytest.raises(ValueError, match="^invalid_explicit_utc_date_range$"):
        local.refresh_synthetic_cumulative_sum(_plan(), daily, start_utc=_END, end_utc=_START,
                                               window_dependency="cumulative_sum")
    with pytest.raises(ValueError, match="^synthetic_fixture_limit$"):
        local.refresh_synthetic_cumulative_sum(_plan(), daily, start_utc=_START, end_utc=date(2027, 1, 1),
                                               window_dependency="cumulative_sum")
    print("unselected/failed, no in-range change, invalid date range and oversized suffix: calculator calls=0")
