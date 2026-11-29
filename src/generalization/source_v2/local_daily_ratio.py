"""Apply the synthetic ratio calculator only to verified changed UTC periods."""
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from fractions import Fraction
from typing import Literal

from .aggregate_ratio import divide_aggregates
from .event_refresh_periods import SyntheticEventRefreshPeriods


_RatioStatus = Literal["computed", "zero_denominator", "missing_aggregates"]


@dataclass(frozen=True)
class SyntheticDailyRatio:
    day_utc: date
    status: _RatioStatus
    numerator: int | None
    denominator: int | None
    value: Fraction | None


def refresh_synthetic_daily_ratio(
    plan: SyntheticEventRefreshPeriods,
    numerators: Mapping[date, int | None], denominators: Mapping[date, int | None], *,
    proportion: bool,
) -> tuple[SyntheticDailyRatio, ...] | None:
    """Compare independent same-day totals; return None when the plan is not ready."""
    if plan.status != "ready_offline":
        return None

    rows: list[SyntheticDailyRatio] = []
    # Only read the deduplicated days in the plan, preserving real zero totals.
    for period in plan.day_aggregate:
        day = period.start
        numerator, denominator = numerators.get(day), denominators.get(day)
        rows.append(SyntheticDailyRatio(day, *_ratio_values(numerator, denominator, proportion=proportion)))
    return tuple(rows)


@dataclass(frozen=True)
class SyntheticMonthlyRatio:
    month_utc: date
    status: _RatioStatus
    numerator: int | None
    denominator: int | None
    value: Fraction | None


def refresh_synthetic_monthly_ratio(
    plan: SyntheticEventRefreshPeriods,
    numerators: Mapping[date, int | None], denominators: Mapping[date, int | None], *,
    proportion: bool,
) -> tuple[SyntheticMonthlyRatio, ...] | None:
    """Divide independent whole-month totals keyed by the first date of each UTC month."""
    if plan.status != "ready_offline":
        return None

    # Use base monthly impact only, not months added by comparison dependencies.
    return tuple(
        SyntheticMonthlyRatio(month, *_ratio_values(numerators.get(month), denominators.get(month),
                                                    proportion=proportion))
        for month in (period.start for period in plan.month_aggregate)
    )


def _ratio_values(
    numerator: int | None, denominator: int | None, *, proportion: bool,
) -> tuple[_RatioStatus, int | None, int | None, Fraction | None]:
    # Share the daily and monthly distinction between missing and observed zero totals.
    if numerator is None or denominator is None:
        return "missing_aggregates", numerator, denominator, None
    ratio = divide_aggregates(numerator, denominator, proportion=proportion)
    status = "zero_denominator" if ratio.denominator == 0 else "computed"
    return status, ratio.numerator, ratio.denominator, ratio.value
