"""Build a local trailing-average candidate only after a full UTC replay agrees."""
from collections.abc import Mapping
from datetime import date

from ._mart_checks import check_return, collect_checks
from .daily_aggregate_candidate import prepare_daily_aggregate
from .event_refresh_periods import SyntheticEventRefreshPeriods
from .local_day_comparison import compare_synthetic_refresh_days
from .local_moving_average_comparison import _require_comparable_period, compare_synthetic_seven_day_average
from .month_window_boundary import UTCObservationRange
from .moving_average import SyntheticSevenDayAverage

_Rows = tuple[tuple[date, SyntheticSevenDayAverage], ...]


def refresh_verified_synthetic_seven_day_average(
    config, name: str, plan: SyntheticEventRefreshPeriods,
    prior: Mapping[date, SyntheticSevenDayAverage], updated_events: tuple[tuple[str, str, int], ...], *,
    period: UTCObservationRange | None, incremental_scope: UTCObservationRange | None,
    full_scope: UTCObservationRange | None,
) -> _Rows | None:
    """Return a complete verified candidate; the caller owns any adoption.

    A refused plan or non-matching replay returns None. Invalid period, observation
    or fixture evidence raises without returning any candidate rows.
    """
    if plan.status != 'ready_offline':
        return None
    start, end = _require_comparable_period(period, incremental_scope, full_scope)
    assert full_scope is not None  # The shared evidence gate checks its exact type.
    daily = prepare_daily_aggregate(config, name, updated_events)
    if daily.status != 'ready_offline':
        raise ValueError(daily.reason or 'moving_average_daily_rebuild_failed')
    full_scope.require_days((date.fromisoformat(day) for day, _, _ in daily.rows),
                            reason='moving_average_event_outside_observation')
    delta = compare_synthetic_refresh_days(plan, daily, window_dependency='trailing_7_days', period=period)
    if delta is None:
        return None

    # Splice only requested dates into a new result; reuse retained row objects as-is.
    affected = {row.as_of_utc: row for row in delta}
    if len(affected) != len(delta):
        return None
    combined: dict[date, SyntheticSevenDayAverage] = {}
    for ordinal in range(start, end):
        day = date.fromordinal(ordinal)
        row = affected[day] if day in affected else prior.get(day)
        if row is not None:
            combined[day] = row

    # Rebuild again from raw input, not from the candidate's daily or trailing aggregates.
    with collect_checks() as seen:
        reports = compare_synthetic_seven_day_average(
            config, name, combined, updated_events,
            period=period, incremental_scope=incremental_scope, full_scope=full_scope,
        )
        if any(report.status != 'matched_offline' for report in reports):
            return None
        keys = tuple((row.as_of_utc,) for row in combined.values())
        check_return(keys, ('moving_average_raw',), seen)
        if tuple(report.day_utc for report in reports) != tuple(combined):
            return None
    return tuple(combined.items())
