"""Exercise only planned UTC months through the existing comparison policy."""
from datetime import date, datetime, timedelta
from fractions import Fraction
from typing import Literal

import pytest

from generalization.source_v2 import local_month_comparison as local
from generalization.source_v2.daily_aggregate_candidate import prepare_daily_aggregate
from generalization.source_v2.event_refresh_periods import DirectEventChange, plan_synthetic_event_refresh_periods
from generalization.cli import _load
from test_elp_mart_plan_daily_generation import SYNTHETIC


_DEC, _JAN, _FEB = date(2026, 12, 1), date(2027, 1, 1), date(2027, 2, 1)


def _plan(*, dependency: Literal["previous_month"] | None = "previous_month", missing_time=False):
    return plan_synthetic_event_refresh_periods(
        (("changed", "p", 1),), (), changes=(DirectEventChange(
            "changed", "modified", datetime.fromisoformat("2026-12-01T00:00:00Z"),
            None if missing_time else datetime.fromisoformat("2026-12-01T00:00:00Z"),
        ),), confirmed_event_times=(), changed_product_keys=(), key_verified=True,
        window_dependency=dependency,
    )


def _daily(prior, *, omit_december=False):
    # Explicit zero-amount events attest days; dropping days does not impute zeros.
    days = (_DEC + timedelta(days=i) for i in range((_FEB - _DEC).days))
    rows = tuple((day.isoformat(), f"{day}T00:00:00Z", prior if day == _DEC else 160 if day == _JAN else 0)
                 for day in days if not omit_december or day >= _JAN)
    daily = prepare_daily_aggregate(_load(SYNTHETIC), "daily_event_totals", rows)
    assert daily.status == "ready_offline"
    return daily


def _january(daily, *, start=_DEC, end=_FEB):
    result = local.compare_synthetic_refresh_months(_plan(), daily, observed_from=start, observed_until=end)
    assert result is not None
    assert tuple(row.month_utc for row in result) == (_DEC, _JAN)
    january = result[1]
    values = (january.status, january.previous_value, january.current_value, january.change_rate)
    print(f"January {start}..{end}: {values}; missing_days={len(january.missing_days)}")
    return values


def test_only_december_change_updates_same_january_comparison():
    before, after = _daily(120), _daily(80)
    assert tuple(row for row in before.rows if row[0] >= _JAN.isoformat()) == tuple(
        row for row in after.rows if row[0] >= _JAN.isoformat())
    assert _january(before) == ("complete", 120, 160, Fraction(1, 3))
    assert _january(after) == ("complete", 80, 160, Fraction(1))


@pytest.mark.parametrize(("prior", "omit", "start", "end", "expected"), [
    (120, True, _DEC, _FEB, ("partial_observation", None, 160, None)),
    (120, False, _JAN, _FEB, ("previous_outside_observation", None, 160, None)),
    (120, False, _DEC, date(2027, 1, 31), ("partial_observation", 120, None, None)),
    (0, False, _DEC, _FEB, ("previous_value_out_of_scope", 0, 160, None)),
])
def test_january_does_not_emit_rate_without_required_evidence(prior, omit, start, end, expected):
    assert _january(_daily(prior, omit_december=omit), start=start, end=end) == expected


def test_unconfirmed_or_failed_plan_never_calls_calculator(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("held plan reached comparison")

    monkeypatch.setattr(local, "compare_synthetic_month_amount", forbidden)
    daily = _daily(120)
    for plan in (_plan(dependency=None), _plan(missing_time=True)):
        assert local.compare_synthetic_refresh_months(plan, daily, observed_from=_DEC, observed_until=_FEB) is None
    baseline = _plan(dependency=None)
    assert (baseline.day_aggregate, baseline.month_aggregate) == (_plan().day_aggregate, _plan().month_aggregate)
    print("unconfirmed/failed plan: comparison calls=0; result=None; default aggregates unchanged")
