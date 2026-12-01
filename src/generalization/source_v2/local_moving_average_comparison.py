"""Compare synthetic incremental trailing averages to a raw-input full replay."""
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, timedelta
from fractions import Fraction
from typing import Literal

from ._mart_checks import require_check
from .daily_aggregate_candidate import prepare_daily_aggregate
from .event_time_join_local import _MAX_FIXTURE_ROWS
from .month_window_boundary import UTCObservationRange
from .moving_average import SyntheticSevenDayAverage, _WINDOW_DAYS

_Status = Literal['matched_offline', 'mismatch_offline', 'missing_incremental']
_FIELDS = ('window_start', 'averages', 'observed_days', 'missing_days', 'partial_period')


@dataclass(frozen=True)
class SyntheticSevenDayComparison:
    """Per-day comparison only; no action is taken on a difference."""

    day_utc: date
    status: _Status
    differing_fields: tuple[str, ...] = ()


def compare_synthetic_seven_day_average(
    config, name: str, incremental: Mapping[date, SyntheticSevenDayAverage],
    updated_events: tuple[tuple[str, str, int], ...], *,
    period: UTCObservationRange | None, incremental_scope: UTCObservationRange | None,
    full_scope: UTCObservationRange | None,
) -> tuple[SyntheticSevenDayComparison, ...]:
    """Replay every date in the shared explicit output period from raw synthetic events.

    The half-open observation scopes must match and cover the trailing context.
    Dates inside an attested range can still lack a daily observation.
    """
    start, end = _require_comparable_period(period, incremental_scope, full_scope)
    assert full_scope is not None  # The shared evidence gate checks its exact type.

    # Validate and rebuild daily buckets from the raw snapshot, never from incremental output.
    daily = prepare_daily_aggregate(config, name, updated_events)
    if daily.status != 'ready_offline':
        raise ValueError(daily.reason or 'moving_average_daily_rebuild_failed')
    full_scope.require_days((date.fromisoformat(day) for day, _, _ in daily.rows),
                            reason='moving_average_event_outside_observation')

    raw = tuple((date.fromisoformat(timestamp[:10]), amount) for _, timestamp, amount in updated_events)
    reports: list[SyntheticSevenDayComparison] = []
    for ordinal in range(start, end):
        day = date.fromordinal(ordinal)
        expected = _direct_seven_day_average(raw, day)
        actual = incremental.get(day)
        if actual is None:
            # The full replay still produced a record for this day, even if its average is undefined.
            reports.append(SyntheticSevenDayComparison(day, 'missing_incremental'))
            continue
        if type(actual) is not SyntheticSevenDayAverage or actual.as_of_utc != day:
            raise ValueError('invalid_incremental_moving_average_row')
        if actual.averages is not None and (
            type(actual.averages) is not tuple or len(actual.averages) != 2
            or any(type(value) is not Fraction for value in actual.averages)
        ):
            raise ValueError('invalid_incremental_moving_average_row')
        differences = tuple(field for field in _FIELDS if getattr(actual, field) != getattr(expected, field))
        reports.append(SyntheticSevenDayComparison(day, 'mismatch_offline' if differences else 'matched_offline',
                                                  differences))
    if all(report.status == 'matched_offline' for report in reports):
        require_check('moving_average_raw', True, 'independent_moving_average_mismatch')
    return tuple(reports)


def _direct_seven_day_average(raw, day):
    first = day - timedelta(days=_WINDOW_DAYS - 1)
    inside = [(event_day, amount) for event_day, amount in raw if first <= event_day <= day]
    observed = {event_day for event_day, _ in inside}
    missing = tuple(key for offset in range(_WINDOW_DAYS)
                    if (key := first + timedelta(days=offset)) not in observed)
    averages = None if missing else (
        Fraction(len(inside), _WINDOW_DAYS),
        Fraction(sum(amount for _, amount in inside), _WINDOW_DAYS),
    )
    return SyntheticSevenDayAverage(first, day, averages, len(observed), missing, bool(missing))


def _require_comparable_period(
    period: UTCObservationRange | None, incremental_scope: UTCObservationRange | None,
    full_scope: UTCObservationRange | None,
) -> tuple[int, int]:
    """Validate shared observation evidence before either calculation reads inputs."""
    if type(period) is not UTCObservationRange:
        raise ValueError('moving_average_period_unconfirmed')
    if type(incremental_scope) is not UTCObservationRange or type(full_scope) is not UTCObservationRange:
        raise ValueError('moving_average_observation_unconfirmed')
    if incremental_scope != full_scope:
        raise ValueError('moving_average_observation_mismatch')
    start, end = period.start.toordinal(), period.end.toordinal()
    if start - (_WINDOW_DAYS - 1) < full_scope.start.toordinal() or period.end > full_scope.end:
        raise ValueError('moving_average_window_outside_observation')
    if end - start > _MAX_FIXTURE_ROWS:
        raise ValueError('synthetic_fixture_limit')
    return start, end
