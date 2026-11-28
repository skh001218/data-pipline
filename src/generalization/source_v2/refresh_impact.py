"""Calculate only the confirmed UTC period impact of one synthetic timestamp correction."""
from calendar import monthrange
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Literal


@dataclass(frozen=True, order=True)
class Period:
    start: date
    end_exclusive: date


@dataclass(frozen=True)
class RefreshImpact:
    before_day: date
    after_day: date
    day_partitions: tuple[str, ...]
    day_aggregate: tuple[Period, ...]
    month_aggregate: tuple[Period, ...]
    month_window: tuple[Period, ...] | None
    window_hold_reason: str | None
    execution_ready: Literal[False] = field(default=False, init=False)


def _utc_day(timestamp: datetime) -> date:
    # Match the existing UTC event-day convention; never infer a timezone.
    if type(timestamp) is not datetime or timestamp.utcoffset() != timedelta(0):
        raise ValueError("utc_before_and_after_required")
    return timestamp.date()


def _month(start: date) -> Period:
    # Use Gregorian month length as in month_window_boundary, not a fixed day count.
    return Period(start, start + timedelta(days=monthrange(start.year, start.month)[1]))


def plan_synthetic_timestamp_correction(
    before: datetime, after: datetime, *, window_dependency: Literal["previous_month"] | None,
) -> RefreshImpact:
    """Mark potential impact for both images; never fill gaps or schedule a refresh."""
    old_day, new_day = _utc_day(before), _utc_day(after)
    days = sorted({old_day, new_day})
    starts = sorted({day.replace(day=1) for day in days})
    try:
        daily = tuple(Period(day, day + timedelta(days=1)) for day in days)
        monthly = tuple(_month(start) for start in starts)
    except OverflowError:
        raise ValueError("unrepresentable_aggregate_period") from None

    # Only the expressly selected previous-calendar-month dependency is expanded.
    windows = None
    reason = "window_dependency_unconfirmed"
    if window_dependency == "previous_month":
        try:
            windows = tuple(sorted(set(monthly) | {_month(month.end_exclusive) for month in monthly}))
            reason = None
        except OverflowError:
            reason = "unrepresentable_window_period"
    return RefreshImpact(old_day, new_day, tuple(f"event_date={day.isoformat()}" for day in days),
                         daily, monthly, windows, reason)
