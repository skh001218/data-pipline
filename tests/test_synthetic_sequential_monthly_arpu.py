"""Verify caller-owned sequential refresh of whole-month synthetic ARPU."""
from datetime import date, datetime
from decimal import Decimal
from fractions import Fraction

import pytest

from generalization.source_v2.event_refresh_periods import DirectEventChange, plan_synthetic_event_refresh_periods
from generalization.source_v2.local_monthly_distinct_ratio import refresh_synthetic_monthly_arpu


_JAN, _FEB, _MAR = (date(2026, month, 1) for month in (1, 2, 3))


def _plan(*changes):
    # Derive the impact from confirmed changes rather than constructing target months by hand.
    plan = plan_synthetic_event_refresh_periods(
        tuple((change.event_id, "p", i) for i, change in enumerate(changes, 1)), (),
        changes=changes, confirmed_event_times=(), changed_product_keys=(), key_verified=True,
    )
    assert plan.status == "ready_offline"
    return plan


def _full_reference(revenues, users):
    # Recompute all months independently using only the final source rows.
    return tuple(
        (month, "computed", total, count, total / count)
        for month in sorted(revenues)
        for total in (sum((Fraction(amount) for _, amount in revenues[month]), Fraction(0)),)
        for count in (len({key for _, key in users[month]}),)
    )


def _observed(rows_by_month):
    # Keep the actual Decimal amount for an exact comparison with the rational reference.
    return tuple((month, row.status, row.numerator, row.denominator, row.value)
                 for month, row in sorted(rows_by_month.items()))


def test_failed_monthly_arpu_refresh_preserves_last_success_until_verified_recovery():
    jan_end, feb_start, mar_day = date(2026, 1, 31), _FEB, date(2026, 3, 12)
    jan_event = datetime.fromisoformat("2026-01-31T23:59:59Z")
    feb_event = datetime.fromisoformat("2026-02-01T00:00:00Z")
    mar_event = datetime.fromisoformat("2026-03-12T12:00:00Z")
    seed = _plan(*(DirectEventChange(key, "added", None, instant) for key, instant in (
        ("moved", jan_event), ("feb", feb_event), ("march", mar_event),
    )))
    changed = _plan(DirectEventChange("moved", "modified", jan_event, feb_event))

    # The moved event changes the revenue and the distinct count of each affected month.
    jan_keep = ((date(2026, 1, 5), Decimal("4.100")),)
    feb_keep = ((date(2026, 2, 20), Decimal("3.02")),)
    mar_keep = ((mar_day, Decimal("2.75")),)
    moved = Decimal("1.125")
    revenues_before = {_JAN: (*jan_keep, (jan_end, moved)), _FEB: feb_keep, _MAR: mar_keep}
    users_before = {
        _JAN: ((date(2026, 1, 5), "a"), (jan_end, "b")),
        _FEB: ((date(2026, 2, 20), "c"), (date(2026, 2, 21), "c")),
        _MAR: ((mar_day, "d"),),
    }
    final_revenues = {_JAN: jan_keep, _FEB: (*feb_keep, (feb_start, moved)), _MAR: mar_keep}
    final_users = {**users_before, _JAN: users_before[_JAN][:1], _FEB: (*users_before[_FEB], (feb_start, "b"))}
    invalid_revenues = {**final_revenues, _FEB: (*feb_keep, (feb_start, Decimal("NaN")))}

    # Only the caller owns successful rows; update them only after a call returns.
    caller_rows = {}

    def apply(plan, revenues, users):
        result = refresh_synthetic_monthly_arpu(plan, revenues, users)
        assert result is not None
        caller_rows.update((row.month_utc, row) for row in result)
        return tuple(row.month_utc for row in result)

    assert apply(seed, revenues_before, users_before) == (_JAN, _FEB, _MAR)
    initial = _observed(caller_rows)
    assert initial == _full_reference(revenues_before, users_before)
    kept = caller_rows.copy()
    with pytest.raises(ValueError, match="^synthetic_finite_revenue_required$"):
        apply(changed, invalid_revenues, final_users)
    assert _observed(caller_rows) == initial
    assert all(caller_rows[month] is row for month, row in kept.items())
    print(f"seed={initial}; failed=synthetic_finite_revenue_required; preserved={_observed(caller_rows)}")

    targets = apply(changed, final_revenues, final_users)
    assert targets == (_JAN, _FEB)
    assert caller_rows[_MAR] is kept[_MAR]
    assert caller_rows[_JAN] != kept[_JAN] and caller_rows[_FEB] != kept[_FEB]
    expected = _full_reference(final_revenues, final_users)
    assert _observed(caller_rows) == expected
    print(f"refresh targets={targets}; final={_observed(caller_rows)}; independent full={expected}; March same object=True")
