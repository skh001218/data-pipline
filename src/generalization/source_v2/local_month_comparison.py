"""Evaluate only the confirmed UTC months in a synthetic comparison plan."""
from datetime import date

from .daily_aggregate_candidate import DailyAggregateCandidate
from .event_refresh_periods import SyntheticEventRefreshPeriods
from .month_window_boundary import UTCObservationRange
from .previous_period_change import SyntheticMonthChange, compare_synthetic_month_amount


def compare_synthetic_refresh_months(
    plan: SyntheticEventRefreshPeriods, daily: DailyAggregateCandidate, *,
    observed_from: date, observed_until: date,
) -> tuple[SyntheticMonthChange, ...] | None:
    """Return target-month diagnostics, or None when the comparison plan is held."""
    # Keep a held plan distinct from a ready plan with no affected months.
    if plan.status != "ready_offline" or plan.month_window is None or plan.window_hold_reason is not None:
        return None
    scope = UTCObservationRange(observed_from, observed_until)
    # Forward explicit bounds and the checked snapshot without filling missing days.
    return tuple(compare_synthetic_month_amount(
        daily, month_utc=month.start, observed_from=scope.start, observed_until=scope.end,
    ) for month in plan.month_window)
