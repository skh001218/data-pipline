"""Calculate affected monthly ratios from independent synthetic raw key snapshots."""
from collections.abc import Mapping
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Literal

from .event_refresh_periods import SyntheticEventRefreshPeriods
from .event_time_join_local import _MAX_FIXTURE_ROWS
from .local_daily_ratio import SyntheticMonthlyRatio, refresh_synthetic_monthly_ratio
from .month_window_boundary import utc_month_start
from .monthly_distinct import count_synthetic_monthly_distinct
from .refresh_overlap import run_synthetic_refresh_once


_RawKeys = tuple[tuple[date, str], ...]


def refresh_synthetic_monthly_distinct_ratio(
    plan: SyntheticEventRefreshPeriods,
    numerator_months: Mapping[date, _RawKeys | None],
    denominator_months: Mapping[date, _RawKeys | None], *,
    proportion: bool,
) -> tuple[SyntheticMonthlyRatio, ...] | None:
    """Use caller-confirmed whole-month snapshots keyed by UTC month start.

    A missing key or None means unavailable; an explicit empty tuple attests
    a whole month with no source rows. Row dates do not prove coverage.
    """
    if plan.status != "ready_offline":
        return None

    # Aggregate each independent snapshot only for confirmed base impact months.
    numerators: dict[date, int | None] = {}
    denominators: dict[date, int | None] = {}
    for period in plan.month_aggregate:
        month = period.start
        numerators[month] = _whole_month_distinct(month, numerator_months.get(month))
        denominators[month] = _whole_month_distinct(month, denominator_months.get(month))
    return refresh_synthetic_monthly_ratio(plan, numerators, denominators, proportion=proportion)


def _whole_month_distinct(month: date, rows: _RawKeys | None) -> int | None:
    if rows is None:
        return None
    # Reject misbucketed data rather than filtering it into an apparent complete snapshot.
    if any(utc_month_start(day) != month for day, _key in rows):
        raise ValueError("raw_row_outside_ratio_month")
    counts = count_synthetic_monthly_distinct(rows)
    # The existing calculator emits no group for an explicitly empty snapshot.
    return counts[0][1] if rows else 0


_RevenueRows = tuple[tuple[date, Decimal], ...]
# Bound exact integer scaling for this synthetic path, not the business precision or rounding policy.
_MAX_SYNTHETIC_DECIMAL_DIGITS = 4096


def refresh_synthetic_monthly_arpu(
    plan: SyntheticEventRefreshPeriods,
    revenue_months: Mapping[date, _RevenueRows | None],
    user_months: Mapping[date, _RawKeys | None],
) -> tuple[SyntheticMonthlyRatio, ...] | None:
    """Divide caller-attested whole UTC month revenue by distinct users.

    Month keys are UTC month starts. An absent key or None means unavailable;
    an explicit empty tuple attests that the complete snapshot contains no rows.
    Coverage is never inferred from individual dates or keys.
    """
    if plan.status != "ready_offline":
        return None

    revenues: dict[date, Decimal | None] = {}
    users: dict[date, int | None] = {}
    # Read only selected base months, and validate both sources before dividing.
    for period in plan.month_aggregate:
        month = period.start
        revenue_rows, user_rows = revenue_months.get(month), user_months.get(month)
        if any(rows is not None and len(rows) > _MAX_FIXTURE_ROWS for rows in (revenue_rows, user_rows)):
            raise ValueError("synthetic_fixture_limit")
        revenues[month] = _whole_month_revenue(month, revenue_rows)
        users[month] = _whole_month_distinct(month, user_rows)
    return refresh_synthetic_monthly_ratio(plan, revenues, users, proportion=False)


def refresh_synthetic_monthly_arpu_once(
    plan: SyntheticEventRefreshPeriods,
    revenue_months: Mapping[date, _RevenueRows | None],
    user_months: Mapping[date, _RawKeys | None],
    *,
    scratch: Path,
    mart_id: str,
) -> tuple[Literal["ran_offline", "skipped_overlap"], tuple[SyntheticMonthlyRatio, ...] | None]:
    """Try a refresh under the caller's private per-mart lock; do not apply its rows.

    The lock outcome is separate from the original refresh result. A skipped
    call has no rows; a run returns the original rows or None and propagates errors.
    """
    rows: tuple[SyntheticMonthlyRatio, ...] | None = None

    def refresh() -> None:
        nonlocal rows
        # Keep all calculation and both input reads behind the existing lock.
        rows = refresh_synthetic_monthly_arpu(plan, revenue_months, user_months)

    status = run_synthetic_refresh_once(scratch, mart_id, refresh)
    return status, rows


def _whole_month_revenue(month: date, rows: _RevenueRows | None) -> Decimal | None:
    if rows is None:
        return None
    terms: list[tuple[int, int]] = []
    for day, amount in rows:
        if utc_month_start(day) != month:
            raise ValueError("raw_row_outside_ratio_month")
        if type(amount) is not Decimal or not amount.is_finite():
            raise ValueError("synthetic_finite_revenue_required")
        sign, digits, exponent = amount.as_tuple()
        assert isinstance(exponent, int)  # Finite Decimal exponents are integers.
        if len(digits) > _MAX_SYNTHETIC_DECIMAL_DIGITS or abs(exponent) > _MAX_SYNTHETIC_DECIMAL_DIGITS:
            raise ValueError("synthetic_revenue_size_limit")
        coefficient = 0
        for digit in digits:
            coefficient = coefficient * 10 + digit
        terms.append((-coefficient if sign else coefficient, exponent))

    # Align coefficients at the smallest exponent and sum integers. Both Decimal
    # constructors below are exact and do not use the caller's precision or traps.
    scale = min((exponent for _, exponent in terms), default=0)
    total = sum(coefficient * 10 ** (exponent - scale) for coefficient, exponent in terms)
    sign, digits, _ = Decimal(total).as_tuple()
    return Decimal((sign, digits, scale))
