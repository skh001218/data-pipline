"""Verify affected UTC month ratios from independent whole-month totals."""
from collections import Counter
from datetime import date, datetime
from fractions import Fraction

import pytest

from generalization.source_v2 import local_daily_ratio as local
from generalization.source_v2.event_refresh_periods import DirectEventChange, plan_synthetic_event_refresh_periods


_JAN, _FEB, _MAR = (date(2026, month, 1) for month in (1, 2, 3))


def _plan(*, missing_time=False):
    return plan_synthetic_event_refresh_periods(
        (("moved", "p", 1),), (),
        changes=(DirectEventChange("moved", "modified", datetime.fromisoformat("2026-01-31T23:59:59Z"),
                                   None if missing_time else datetime.fromisoformat("2026-02-01T00:00:00Z")),),
        confirmed_event_times=(), changed_product_keys=(), key_verified=True,
        window_dependency="previous_month",
    )


def _month_totals(daily):
    # Each independent fixture includes unchanged days elsewhere in the same month.
    totals = Counter()
    for day, value in daily:
        totals[date.fromisoformat(day).replace(day=1)] += value
    return totals


def test_cross_month_change_uses_full_month_totals_only(monkeypatch):
    numerators = _month_totals((("2026-01-05", 1), ("2026-01-31", 1), ("2026-02-01", 1),
                                ("2026-02-20", 2), ("2026-03-01", 4)))
    denominators = _month_totals((("2026-01-05", 5), ("2026-01-31", 1), ("2026-02-01", 2),
                                  ("2026-02-20", 7), ("2026-03-01", 8)))
    calls = []
    divide = local.divide_aggregates

    def counted(numerator, denominator, *, proportion):
        calls.append((numerator, denominator, proportion))
        return divide(numerator, denominator, proportion=proportion)

    monkeypatch.setattr(local, "divide_aggregates", counted)
    plan = _plan()
    assert plan.month_window is not None and tuple(p.start for p in plan.month_window) == (_JAN, _FEB, _MAR)
    rows = local.refresh_synthetic_monthly_ratio(plan, numerators, denominators, proportion=True)
    assert rows is not None
    assert tuple((r.month_utc, r.status, r.numerator, r.denominator, r.value) for r in rows) == (
        (_JAN, "computed", 2, 6, Fraction(1, 3)), (_FEB, "computed", 3, 9, Fraction(1, 3)),
    )
    assert calls == [(2, 6, True), (3, 9, True)]
    print(f"monthly={rows!r}; calls={calls!r}")


def test_zero_denominator_is_not_missing_and_failed_plan_never_calculates(monkeypatch):
    calls = []
    divide = local.divide_aggregates

    def counted(numerator, denominator, *, proportion):
        calls.append((numerator, denominator, proportion))
        return divide(numerator, denominator, proportion=proportion)

    monkeypatch.setattr(local, "divide_aggregates", counted)
    plan = _plan()
    rows = local.refresh_synthetic_monthly_ratio(plan, {_JAN: 3, _FEB: 0}, {_JAN: 0}, proportion=True)
    assert rows is not None
    assert tuple((r.month_utc, r.status, r.numerator, r.denominator, r.value) for r in rows) == (
        (_JAN, "zero_denominator", 3, 0, None), (_FEB, "missing_aggregates", 0, None, None),
    )
    missing = local.refresh_synthetic_monthly_ratio(plan, {}, {_FEB: 6}, proportion=True)
    assert missing is not None and (missing[1].status, missing[1].numerator, missing[1].denominator) == (
        "missing_aggregates", None, 6,
    )
    assert calls == [(3, 0, True)]
    failed = _plan(missing_time=True)
    assert failed.status == "unknown" and failed.reasons == ("missing_event_timestamp",)
    assert local.refresh_synthetic_monthly_ratio(failed, {_JAN: 3}, {_JAN: 6}, proportion=True) is None
    assert calls == [(3, 0, True)]
    with pytest.raises(ValueError, match="^proportion_out_of_range$"):
        local.refresh_synthetic_monthly_ratio(plan, {_JAN: 7}, {_JAN: 6}, proportion=True)
    print(f"zero/missing={rows!r}; missing numerator={missing[1]!r}; failed plan calls=0")
