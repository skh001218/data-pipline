"""Verify that planned synthetic ratios distinguish zero from missing evidence."""
from datetime import date
from fractions import Fraction

import pytest

from generalization.source_v2 import local_daily_ratio as local
from test_synthetic_event_refresh_periods import _plan


_NORMAL, _ZERO, _NO_DENOMINATOR, _NO_NUMERATOR, _UNRELATED = map(date.fromisoformat, (
    "2026-01-09", "2026-01-31", "2026-02-01", "2026-03-12", "2026-02-02",
))


def test_ratio_uses_only_affected_days_with_both_inputs(monkeypatch):
    calls = []
    divide = local.divide_aggregates

    def counted(numerator, denominator, *, proportion):
        calls.append((numerator, denominator, proportion))
        return divide(numerator, denominator, proportion=proportion)

    monkeypatch.setattr(local, "divide_aggregates", counted)
    # A real zero denominator must reach the calculator; missing and unrelated values must not.
    numerator = {_NORMAL: 2, _ZERO: 3, _NO_DENOMINATOR: 0, _UNRELATED: 5}
    denominator = {_NORMAL: 6, _ZERO: 0, _NO_NUMERATOR: 9, _UNRELATED: 10}
    rows = local.refresh_synthetic_daily_ratio(_plan(), numerator, denominator, proportion=True)
    assert rows is not None
    observed = tuple((row.day_utc.isoformat(), row.status, row.numerator, row.denominator, row.value) for row in rows)
    assert observed == (
        ("2026-01-09", "computed", 2, 6, Fraction(1, 3)),
        ("2026-01-31", "zero_denominator", 3, 0, None),
        ("2026-02-01", "missing_aggregates", 0, None, None),
        ("2026-03-12", "missing_aggregates", None, 9, None),
    )
    assert calls == [(2, 6, True), (3, 0, True)]
    print(f"rows={observed}; calculator calls={calls}")


def test_failed_plan_does_not_call_ratio_calculator(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("failed plan reached the ratio calculator")

    monkeypatch.setattr(local, "divide_aggregates", forbidden)
    plan = _plan(key_verified=False)
    assert plan.status == "unknown"
    assert local.refresh_synthetic_daily_ratio(plan, {_NORMAL: 2}, {_NORMAL: 6}, proportion=True) is None
    print("failed plan: result=None; calculator calls=0")
