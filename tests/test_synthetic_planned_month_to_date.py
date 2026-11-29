"""Verify month-to-date refresh targets and incomplete observed totals."""
from datetime import date, datetime, timedelta

import pytest

from generalization.cli import _load
from generalization.source_v2 import local_day_comparison as local
from generalization.source_v2.daily_aggregate_candidate import prepare_daily_aggregate
from generalization.source_v2.event_refresh_periods import DirectEventChange, plan_synthetic_event_refresh_periods
from test_elp_mart_plan_daily_generation import SYNTHETIC


_START = date(2026, 1, 1)
_END = date(2026, 1, 31)
_GAP = date(2026, 1, 15)


def _plan(*, last_only=False, missing=False):
    before = datetime.fromisoformat("2026-01-31T23:59:59Z" if last_only else "2026-01-29T00:00:00Z")
    after = None if missing else datetime.fromisoformat("2026-01-31T23:59:59Z")
    return plan_synthetic_event_refresh_periods(
        (("changed", "p", 1),), (), changes=(DirectEventChange("changed", "modified", before, after),),
        confirmed_event_times=(), changed_product_keys=(), key_verified=True, window_dependency="previous_month",
    )


def _daily(*, gapped=False):
    # A real zero day counts as observed; the February sentinel must not enter January.
    days = (_START + timedelta(days=offset) for offset in range(32))
    events = tuple((day.isoformat(), f"{day}T00:00:00Z", 0 if day == _GAP else 99 if day.month == 2 else 2)
                   for day in days if not gapped or day != _GAP)
    candidate = prepare_daily_aggregate(_load(SYNTHETIC), "daily_event_totals", events)
    assert candidate.status == "ready_offline"
    return candidate


def test_same_month_changes_recompute_each_day_once_and_stop_at_month_end(monkeypatch):
    calls = []
    summarize = local.summarize_synthetic_month_to_date

    def counted(daily, *, as_of_utc):
        calls.append(as_of_utc)
        return summarize(daily, as_of_utc=as_of_utc)

    monkeypatch.setattr(local, "summarize_synthetic_month_to_date", counted)
    plan = _plan()
    result = local.refresh_synthetic_month_to_date(plan, _daily(), window_dependency="month_to_date")
    assert result is not None
    assert tuple(row.as_of_utc for row in result) == tuple(calls) == (date(2026, 1, 29), date(2026, 1, 30), _END)
    assert tuple(row.complete_totals for row in result) == ((29, 56), (30, 58), (31, 60))
    assert tuple(p.start for p in plan.day_aggregate) == (date(2026, 1, 29), _END)
    assert tuple(p.start for p in plan.month_aggregate) == (_START,)
    assert plan.month_window is not None
    assert tuple(p.start for p in plan.month_window) == (_START, date(2026, 2, 1))
    print(f"targets and totals={tuple((str(row.as_of_utc), row.complete_totals) for row in result)}")


def test_month_end_change_with_interior_gap_keeps_only_observed_totals():
    result = local.refresh_synthetic_month_to_date(_plan(last_only=True), _daily(gapped=True), window_dependency="month_to_date")
    assert result is not None
    (row,) = result
    assert (row.as_of_utc, row.observed_totals, row.complete_totals, row.missing_days, row.partial_period) == (
        _END, (30, 60), None, (_GAP,), True,
    )
    print(f"month end={row.as_of_utc}; observed={row.observed_totals}; complete={row.complete_totals}; missing={row.missing_days}")


def test_unselected_or_failed_plan_does_not_reach_month_to_date(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("unselected or failed plan reached the month-to-date calculator")

    monkeypatch.setattr(local, "summarize_synthetic_month_to_date", forbidden)
    daily = _daily()
    assert local.refresh_synthetic_month_to_date(_plan(), daily) is None
    failed = _plan(missing=True)
    assert failed.reasons == ("missing_event_timestamp",)
    assert local.refresh_synthetic_month_to_date(failed, daily, window_dependency="month_to_date") is None
    print("unselected/failed: calculator calls=0; result=None")
