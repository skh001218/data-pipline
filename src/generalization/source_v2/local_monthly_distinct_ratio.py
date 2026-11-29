"""Calculate affected monthly ratios from independent synthetic raw key snapshots."""
from collections.abc import Mapping
from datetime import date

from .event_refresh_periods import SyntheticEventRefreshPeriods
from .local_daily_ratio import SyntheticMonthlyRatio, refresh_synthetic_monthly_ratio
from .month_window_boundary import utc_month_start
from .monthly_distinct import count_synthetic_monthly_distinct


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
