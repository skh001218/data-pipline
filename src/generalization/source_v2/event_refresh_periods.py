"""Map validated synthetic refresh targets to confirmed UTC aggregate periods."""
from calendar import monthrange
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Literal

from .event_refresh_targets import select_synthetic_event_refresh_targets
from .event_time_join_local import Event, Version, _MAX_FIXTURE_ROWS, _key


@dataclass(frozen=True, order=True)
class Period:
    start: date
    end_exclusive: date


def _utc_day(timestamp: datetime) -> date:
    # Match the existing UTC event-day convention; never infer a timezone.
    if type(timestamp) is not datetime or timestamp.utcoffset() != timedelta(0):
        raise ValueError("utc_before_and_after_required")
    return timestamp.date()


def _month(start: date) -> Period:
    # Use Gregorian month length as in month_window_boundary, not a fixed day count.
    return Period(start, start + timedelta(days=monthrange(start.year, start.month)[1]))


@dataclass(frozen=True)
class DirectEventChange:
    event_id: str
    kind: Literal["added", "modified", "deleted"]
    before: datetime | None
    after: datetime | None


@dataclass(frozen=True)
class SyntheticEventRefreshPeriods:
    status: str
    reasons: tuple[str, ...] = ()
    day_aggregate: tuple[Period, ...] = ()
    month_aggregate: tuple[Period, ...] = ()
    month_window: tuple[Period, ...] | None = None
    window_hold_reason: str | None = None
    execution_ready: Literal[False] = field(default=False, init=False)


def plan_synthetic_event_refresh_periods(
    events: tuple[Event, ...], versions: tuple[Version, ...], *,
    changes: tuple[DirectEventChange, ...],
    confirmed_event_times: tuple[tuple[str, datetime], ...],
    changed_product_keys: tuple[str, ...], key_verified: bool,
    window_dependency: Literal["previous_month"] | None = None,
) -> SyntheticEventRefreshPeriods:
    """Use explicit UTC images, never interpreting the join fixture's integer ticks as dates."""
    # Duplicate declarations cannot select one timestamp by input order.
    if (type(changes) is not tuple or len(changes) > _MAX_FIXTURE_ROWS
            or any(type(change) is not DirectEventChange or not _key(change.event_id) for change in changes)
            or type(confirmed_event_times) is not tuple or len(confirmed_event_times) > _MAX_FIXTURE_ROWS
            or any(type(pair) is not tuple or len(pair) != 2 or not _key(pair[0]) for pair in confirmed_event_times)):
        return SyntheticEventRefreshPeriods("reject", ("invalid_refresh_time_evidence",))
    direct = {change.event_id: change for change in changes}
    confirmed = dict(confirmed_event_times)
    if len(direct) != len(changes) or len(confirmed) != len(confirmed_event_times):
        return SyntheticEventRefreshPeriods("reject", ("duplicate_refresh_time_evidence",))

    targets = select_synthetic_event_refresh_targets(
        events, versions, direct_event_ids=tuple(direct),
        changed_product_keys=changed_product_keys, key_verified=key_verified,
    )
    if targets.current_impact_plan.status not in ("safe", "no_candidates"):
        return SyntheticEventRefreshPeriods(targets.current_impact_plan.status, targets.current_impact_plan.reasons)

    # Derive periods only from the appropriate explicit images for each selected ID.
    days: set[date] = set()
    for event_id in targets.event_ids:
        change = direct.get(event_id)
        if change is None:
            times = (confirmed.get(event_id),)
        elif change.kind == "modified":
            times = (change.before, change.after)
        elif change.kind == "deleted" and change.after is None:
            times = (change.before,)
        elif change.kind == "added" and change.before is None:
            times = (change.after,)
        else:
            return SyntheticEventRefreshPeriods("reject", ("invalid_event_change_kind",))
        for timestamp in times:
            if timestamp is None:
                return SyntheticEventRefreshPeriods("unknown", ("missing_event_timestamp",))
            try:
                days.add(_utc_day(timestamp))
            except ValueError:
                return SyntheticEventRefreshPeriods("reject", ("utc_before_and_after_required",))

    # Do not fill intervening days or months; make both grains available atomically.
    starts = sorted({day.replace(day=1) for day in days})
    try:
        daily = tuple(Period(day, day + timedelta(days=1)) for day in sorted(days))
        monthly = tuple(_month(start) for start in starts)
    except OverflowError:
        return SyntheticEventRefreshPeriods("reject", ("unrepresentable_aggregate_period",))
    # Only the expressly selected previous-calendar-month dependency is expanded.
    windows = None
    reason = "window_dependency_unconfirmed"
    if window_dependency == "previous_month":
        try:
            windows = tuple(sorted(set(monthly) | {_month(month.end_exclusive) for month in monthly}))
            reason = None
        except OverflowError:
            reason = "unrepresentable_window_period"
    return SyntheticEventRefreshPeriods(
        "ready_offline", day_aggregate=daily, month_aggregate=monthly,
        month_window=windows, window_hold_reason=reason,
    )
