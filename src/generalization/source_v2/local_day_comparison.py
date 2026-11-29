"""Evaluate explicit day-level windows from confirmed UTC changes."""
from calendar import monthrange
from datetime import date, timedelta
from typing import Literal

from .cumulative_sum import SyntheticCumulativeSum, summarize_synthetic_cumulative_sum
from .daily_aggregate_candidate import DailyAggregateCandidate
from .event_refresh_periods import SyntheticEventRefreshPeriods
from .event_time_join_local import _MAX_FIXTURE_ROWS
from .month_window_boundary import UTCObservationRange
from .moving_average import (
    SyntheticSevenDayAverage,
    _WINDOW_DAYS,
    summarize_synthetic_seven_day_average,
)
from .period_to_date import SyntheticMonthToDate, summarize_synthetic_month_to_date


def compare_synthetic_refresh_days(
    plan: SyntheticEventRefreshPeriods, daily: DailyAggregateCandidate, *,
    window_dependency: Literal["trailing_7_days"] | None = None,
    period: UTCObservationRange | None = None,
) -> tuple[SyntheticSevenDayAverage, ...] | None:
    """Return target-day evidence, or None if no comparison was confirmed."""
    if plan.status != "ready_offline" or window_dependency != "trailing_7_days":
        return None

    # A changed day belongs to trailing windows ending on that day or the next six.
    # Deduplicate overlapping dates and limit optional scopes before calculating any windows.
    bounds = None if period is None else (period.start.toordinal(), period.end.toordinal())
    targets = sorted({change.start + timedelta(days=offset)
                      for change in plan.day_aggregate for offset in range(_WINDOW_DAYS)
                      if bounds is None or bounds[0] <= change.start.toordinal() + offset < bounds[1]})
    return tuple(summarize_synthetic_seven_day_average(daily, as_of_utc=day) for day in targets)


def refresh_synthetic_month_to_date(
    plan: SyntheticEventRefreshPeriods, daily: DailyAggregateCandidate, *,
    window_dependency: Literal["month_to_date"] | None = None,
) -> tuple[SyntheticMonthToDate, ...] | None:
    """Recalculate affected UTC prefixes only for an explicitly selected window."""
    if plan.status != "ready_offline" or window_dependency != "month_to_date":
        return None

    # A month prefix can only depend on changes in that same calendar month.
    # Record the earliest change in each month so overlapping suffixes run once.
    first_changed: dict[date, date] = {}
    for period in plan.day_aggregate:
        day = period.start
        month = day.replace(day=1)
        first_changed[month] = min(day, first_changed.get(month, day))

    return tuple(
        summarize_synthetic_month_to_date(daily, as_of_utc=month.replace(day=day_of_month))
        for month, first in sorted(first_changed.items())
        for day_of_month in range(first.day, monthrange(month.year, month.month)[1] + 1)
    )


def refresh_synthetic_cumulative_sum(
    plan: SyntheticEventRefreshPeriods, daily: DailyAggregateCandidate, *, start_utc: date, end_utc: date,
    window_dependency: Literal["cumulative_sum"] | None = None,
) -> tuple[SyntheticCumulativeSum, ...] | None:
    """Recalculate affected prefixes through the caller's inclusive UTC end."""
    if plan.status != "ready_offline" or window_dependency != "cumulative_sum":
        return None
    if type(start_utc) is not date or type(end_utc) is not date or start_utc > end_utc:
        raise ValueError("invalid_explicit_utc_date_range")

    # Every in-range change affects the suffix through the same end. The first
    # change therefore defines their union; all prefixes retain the original start.
    first = min((period.start for period in plan.day_aggregate if start_utc <= period.start <= end_utc),
                default=None)
    if first is None:
        return ()
    start, stop = first.toordinal(), end_utc.toordinal() + 1
    # Bound materialized results by the existing synthetic fixture row budget.
    if stop - start > _MAX_FIXTURE_ROWS:
        raise ValueError("synthetic_fixture_limit")
    return tuple(summarize_synthetic_cumulative_sum(daily, start_utc=start_utc, as_of_utc=date.fromordinal(day))
                 for day in range(start, stop))
