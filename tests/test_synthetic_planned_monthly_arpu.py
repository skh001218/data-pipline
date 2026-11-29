"""Verify whole-month synthetic revenue per distinct user for affected UTC months."""
from collections.abc import Mapping
from datetime import date
from decimal import Decimal, Inexact, Rounded, localcontext
from fractions import Fraction

import pytest

from generalization.source_v2 import local_monthly_distinct_ratio as local
from test_synthetic_planned_monthly_ratio import _FEB, _JAN, _MAR, _plan


class ReadLog(Mapping):
    """Record accesses and reject scanning or reading a comparison-only month."""

    def __init__(self, data):
        self.data = data
        self.reads = []

    def __getitem__(self, month):
        self.reads.append(month)
        assert month != _MAR
        return self.data[month]

    def __iter__(self):
        raise AssertionError("scope must come from the plan, not the snapshots")

    def __len__(self):
        return len(self.data)


def _revenue(*rows):
    return tuple((date.fromisoformat(day), Decimal(amount)) for day, amount in rows)


def _users(*rows):
    return tuple((date.fromisoformat(day), key) for day, key in rows)


def test_monthly_arpu_reads_only_affected_whole_months():
    # Include unchanged days, mixed decimal scales, a refund, and repeated users.
    revenues = ReadLog({
        _JAN: _revenue(("2026-01-05", "12.34"), ("2026-01-31", "0.006"), ("2026-01-25", "-1.11")),
        _FEB: _revenue(("2026-02-01", "2.5"), ("2026-02-20", "1E+1")),
        _MAR: _revenue(("2026-03-01", "999")),
    })
    users = ReadLog({
        _JAN: _users(("2026-01-05", "a"), ("2026-01-31", "a"), ("2026-01-20", "b")),
        _FEB: _users(("2026-02-01", "a"), ("2026-02-20", "a"), ("2026-02-21", "b"), ("2026-02-22", "c")),
        _MAR: _users(("2026-03-01", "a")),
    })
    plan = _plan()
    assert plan.month_window is not None and tuple(p.start for p in plan.month_window) == (_JAN, _FEB, _MAR)
    with localcontext() as context:
        context.prec = 2
        context.traps[Inexact] = context.traps[Rounded] = True
        rows = local.refresh_synthetic_monthly_arpu(plan, revenues, users)
    assert rows is not None
    assert tuple((r.month_utc, r.numerator, r.denominator, r.value) for r in rows) == (
        (_JAN, Decimal("11.236"), 2, Fraction(2809, 500)),
        (_FEB, Decimal("12.5"), 3, Fraction(25, 6)),
    )
    assert revenues.reads == users.reads == [_JAN, _FEB]
    print(f"results={rows}; revenue reads={revenues.reads}; user reads={users.reads}")


def test_attested_empty_month_is_not_missing_and_failed_plan_reads_nothing():
    revenues, users = ReadLog({_JAN: (), _FEB: ()}), ReadLog({_JAN: ()})
    rows = local.refresh_synthetic_monthly_arpu(_plan(), revenues, users)
    assert rows is not None
    assert tuple((r.status, r.numerator, r.denominator, r.value) for r in rows) == (
        ("zero_denominator", Decimal(0), 0, None), ("missing_aggregates", Decimal(0), None, None),
    )
    missing = local.refresh_synthetic_monthly_arpu(_plan(), {}, {_JAN: ()})
    assert missing is not None and (missing[0].status, missing[0].numerator, missing[0].denominator) == (
        "missing_aggregates", None, 0,
    )
    untouched = ReadLog({})
    assert local.refresh_synthetic_monthly_arpu(_plan(missing_time=True), untouched, untouched) is None
    assert untouched.reads == []
    print(f"empty/missing={rows}; missing revenue={missing[0]}; failed reads={untouched.reads}")


@pytest.mark.parametrize(("revenue", "users", "reason"), [
    (_revenue(("2026-02-01", "1.0")), (), "raw_row_outside_ratio_month"),
    ((), _users(("2026-02-01", "a")), "raw_row_outside_ratio_month"),
    (_revenue(("2026-01-05", "NaN")), (), "synthetic_finite_revenue_required"),
    (_revenue(("2026-01-05", "Infinity")), None, "synthetic_finite_revenue_required"),
    (_revenue(("2026-01-05", "1E-4097")), (), "synthetic_revenue_size_limit"),
    (_revenue(("2026-01-05", "1")) * 257, (), "synthetic_fixture_limit"),
    ((), _users(("2026-01-05", "a")) * 257, "synthetic_fixture_limit"),
])
def test_invalid_whole_month_snapshot_is_not_clipped_or_accepted(revenue, users, reason):
    with pytest.raises(ValueError, match=f"^{reason}$"):
        local.refresh_synthetic_monthly_arpu(_plan(), {_JAN: revenue}, {_JAN: users})
