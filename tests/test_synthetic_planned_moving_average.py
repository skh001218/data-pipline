"""Check planned trailing averages across UTC months without filling unseen days."""
from datetime import date, datetime, timedelta
from fractions import Fraction

import pytest

from generalization.cli import _load
from generalization.source_v2 import local_day_comparison as local
from generalization.source_v2.daily_aggregate_candidate import prepare_daily_aggregate
from generalization.source_v2.event_refresh_periods import DirectEventChange, plan_synthetic_event_refresh_periods
from test_elp_mart_plan_daily_generation import SYNTHETIC


def _plan(*, incomplete=False):
    before = datetime.fromisoformat("2026-01-31T23:59:59Z")
    after = None if incomplete else datetime.fromisoformat("2026-02-01T00:00:00Z")
    return plan_synthetic_event_refresh_periods(
        (("moved", "p", 1),), (), changes=(DirectEventChange("moved", "modified", before, after),),
        confirmed_event_times=(), changed_product_keys=(), key_verified=True,
        window_dependency="previous_month",
    )


def _daily(*, gap=False):
    # January 30 has a real zero amount; omission removes the whole day bucket.
    first = date(2026, 1, 25)
    days = (first + timedelta(days=offset) for offset in range(14))
    events = tuple((day.isoformat(), f"{day}T00:00:00Z", 0 if day.day == 30 else 7)
                   for day in days if not gap or day.day != 30)
    daily = prepare_daily_aggregate(_load(SYNTHETIC), "daily_event_totals", events)
    assert daily.status == "ready_offline"
    return daily


def test_changed_days_expand_across_month_and_compute_each_target_once():
    plan = _plan()
    rows = local.compare_synthetic_refresh_days(plan, _daily(), window_dependency="trailing_7_days")
    assert rows is not None
    targets = tuple(row.as_of_utc.isoformat() for row in rows)
    assert targets == ("2026-01-31", "2026-02-01", "2026-02-02", "2026-02-03",
                       "2026-02-04", "2026-02-05", "2026-02-06", "2026-02-07")
    cross = rows[1]
    assert (cross.window_start, cross.observed_days, cross.averages, cross.publication_allowed) == (
        date(2026, 1, 26), 7, (Fraction(1), Fraction(6)), False,
    )
    assert rows[-1].averages == (Fraction(1), Fraction(7))
    assert tuple(p.start.isoformat() for p in plan.day_aggregate) == ("2026-01-31", "2026-02-01")
    assert tuple(p.start.isoformat() for p in plan.month_aggregate) == ("2026-01-01", "2026-02-01")
    assert plan.month_window is not None
    assert tuple(p.start.isoformat() for p in plan.month_window) == ("2026-01-01", "2026-02-01", "2026-03-01")
    print(f"targets={targets}; {cross.window_start}..{cross.as_of_utc}: {cross.averages}; last={rows[-1].averages}")


def test_missing_day_is_not_filled_with_zero():
    rows = local.compare_synthetic_refresh_days(_plan(), _daily(gap=True), window_dependency="trailing_7_days")
    assert rows is not None
    cross = rows[1]
    assert (cross.averages, cross.observed_days, cross.missing_days, cross.partial_period) == (
        None, 6, (date(2026, 1, 30),), True,
    )
    assert rows[-1].averages == (Fraction(1), Fraction(7))
    print(f"gap: as_of={cross.as_of_utc}; averages={cross.averages}; observed={cross.observed_days}; missing={cross.missing_days}")


def test_unconfirmed_or_failed_plan_does_not_reach_calculator(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("unconfirmed or failed plan reached the seven-day calculator")

    monkeypatch.setattr(local, "summarize_synthetic_seven_day_average", forbidden)
    daily = _daily()
    assert local.compare_synthetic_refresh_days(_plan(), daily) is None
    failed = _plan(incomplete=True)
    assert failed.reasons == ("missing_event_timestamp",)
    assert local.compare_synthetic_refresh_days(failed, daily, window_dependency="trailing_7_days") is None
    print("unconfirmed/failed: calculator calls=0; result=None")
