"""Verify exact decimal revenue ratios without changing integer daily ratios."""
from decimal import Decimal, localcontext
from fractions import Fraction

import pytest

from generalization.source_v2 import local_daily_ratio as local
from test_synthetic_planned_monthly_ratio import _FEB, _JAN, _plan


def test_exact_decimal_monthly_ratio_keeps_original_input_and_zero_status():
    # Low Decimal precision exposes any intermediate Decimal division or rounding.
    revenue = Decimal("12.3400")
    with localcontext() as context:
        context.prec = 2
        rows = local.refresh_synthetic_monthly_ratio(
            _plan(), {_JAN: revenue, _FEB: revenue}, {_JAN: 3, _FEB: 0}, proportion=False,
        )
    assert rows is not None
    exact, zero = rows
    assert (exact.status, exact.denominator, exact.value) == ("computed", 3, Fraction(617, 150))
    assert (zero.status, zero.denominator, zero.value) == ("zero_denominator", 0, None)
    assert exact.numerator is revenue and zero.numerator is revenue
    missing = local.refresh_synthetic_monthly_ratio(_plan(), {_JAN: revenue}, {_FEB: 3}, proportion=False)
    assert missing is not None
    assert tuple((r.status, r.numerator, r.denominator, r.value) for r in missing) == (
        ("missing_aggregates", revenue, None, None), ("missing_aggregates", None, 3, None),
    )
    print(f"exact={exact}; zero={zero}; missing={missing}")


@pytest.mark.parametrize(("revenue", "users"), [
    (Decimal("NaN"), 3), (Decimal("sNaN"), 3), (Decimal("Infinity"), 0),
    (Decimal("-Infinity"), None), (12.34, 3), (Decimal("12.3400"), 3.0),
])
def test_invalid_amount_or_user_count_is_rejected(revenue, users):
    with pytest.raises(ValueError, match="^invalid_ratio_aggregates$"):
        local.refresh_synthetic_monthly_ratio(_plan(), {_JAN: revenue}, {_JAN: users}, proportion=False)
    print(f"rejected revenue={revenue}; users={users}")


def test_proportion_guard_and_integer_only_daily_contract_remain():
    with pytest.raises(ValueError, match="^proportion_out_of_range$"):
        local.refresh_synthetic_monthly_ratio(_plan(), {_JAN: Decimal("3.01")}, {_JAN: 3}, proportion=True)
    day = _plan().day_aggregate[0].start
    with pytest.raises(ValueError, match="^invalid_ratio_aggregates$"):
        local.refresh_synthetic_daily_ratio(
            _plan(), {day: Decimal("0.5")}, {day: 1}, proportion=False,  # pyright: ignore[reportArgumentType]
        )
