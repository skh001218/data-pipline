"""Evaluate explicit trailing seven-day comparisons from confirmed UTC changes."""
from datetime import timedelta
from typing import Literal

from .daily_aggregate_candidate import DailyAggregateCandidate
from .event_refresh_periods import SyntheticEventRefreshPeriods
from .moving_average import (
    SyntheticSevenDayAverage,
    _WINDOW_DAYS,
    summarize_synthetic_seven_day_average,
)


def compare_synthetic_refresh_days(
    plan: SyntheticEventRefreshPeriods, daily: DailyAggregateCandidate, *,
    window_dependency: Literal["trailing_7_days"] | None = None,
) -> tuple[SyntheticSevenDayAverage, ...] | None:
    """Return target-day evidence, or None if no comparison was confirmed."""
    if plan.status != "ready_offline" or window_dependency != "trailing_7_days":
        return None

    # A changed day belongs to trailing windows ending on that day or the next six.
    # Deduplicate the overlapping target dates without changing the base plan.
    targets = sorted({period.start + timedelta(days=offset)
                      for period in plan.day_aggregate for offset in range(_WINDOW_DAYS)})
    return tuple(summarize_synthetic_seven_day_average(daily, as_of_utc=day) for day in targets)
