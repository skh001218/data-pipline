"""Apply the synthetic ratio calculator only to verified changed UTC days."""
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from fractions import Fraction
from typing import Literal

from .aggregate_ratio import divide_aggregates
from .event_refresh_periods import SyntheticEventRefreshPeriods


@dataclass(frozen=True)
class SyntheticDailyRatio:
    day_utc: date
    status: Literal["computed", "zero_denominator", "missing_aggregates"]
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
        if numerator is None or denominator is None:
            rows.append(SyntheticDailyRatio(day, "missing_aggregates", numerator, denominator, None))
            continue
        ratio = divide_aggregates(numerator, denominator, proportion=proportion)
        status = "zero_denominator" if ratio.denominator == 0 else "computed"
        rows.append(SyntheticDailyRatio(day, status, ratio.numerator, ratio.denominator, ratio.value))
    return tuple(rows)
