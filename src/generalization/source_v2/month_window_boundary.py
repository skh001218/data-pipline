"""Classify synthetic monthly window inputs without choosing a window formula."""
from calendar import monthrange
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Literal


PreviousStatus = Literal['outside_observation', 'missing_observation',
                         'partial_observation', 'complete_observation']


@dataclass(frozen=True)
class MonthBoundary:
    month: date
    value: int
    partial_period: bool
    previous_status: PreviousStatus
    previous_observed_value: int | None  # Evidence only, not a change or comparison result.


def utc_month_start(utc_day: date) -> date:
    """Return the month key for a caller-supplied UTC calendar day, not an instant."""
    if type(utc_day) is not date:
        raise ValueError('synthetic_utc_day_required')
    return utc_day.replace(day=1)


def period_coverage(start: int, end: int, low: int, high: int) -> Literal['outside', 'partial', 'complete']:
    """Classify half-open bounds by ordinal; this does not attest interior days."""
    if end <= low or high <= start:
        return 'outside'
    return 'complete' if low <= start and end <= high else 'partial'


def _coverage(month: date, low: int, high: int) -> Literal['outside', 'partial', 'complete']:
    # Ordinals keep the end exclusive without constructing a date past December 9999.
    start = month.toordinal()
    end = start + monthrange(month.year, month.month)[1]
    return period_coverage(start, end, low, high)


def inspect_month_windows(values: Mapping[date, int], *, observed_from: date,
                          observed_until: date) -> tuple[MonthBoundary, ...]:
    """Use a caller-attested contiguous [start, end) range of UTC fixture dates.

    Covered dates do not prove that a monthly value was actually supplied. The
    immediately preceding calendar month is used, never the previous available
    row. A partial prior value remains an observation, not approval to compare.
    """
    if type(observed_from) is not date or type(observed_until) is not date or observed_from >= observed_until:
        raise ValueError('invalid_month_observation_range')
    low, high = observed_from.toordinal(), observed_until.toordinal()
    rows = dict(values)
    for month, value in rows.items():
        if type(month) is not date or month.day != 1 or type(value) is not int:
            raise ValueError('invalid_synthetic_month_value')
        if _coverage(month, low, high) == 'outside':
            raise ValueError('month_outside_observation')

    result = []
    for month, value in sorted(rows.items()):
        partial = _coverage(month, low, high) == 'partial'
        # January in year one has no representable predecessor, hence no observation.
        previous = None if month == date.min else (month - timedelta(days=1)).replace(day=1)
        if previous is None or (coverage := _coverage(previous, low, high)) == 'outside':
            result.append(MonthBoundary(month, value, partial, 'outside_observation', None))
        elif previous not in rows:
            result.append(MonthBoundary(month, value, partial, 'missing_observation', None))
        else:
            status = 'partial_observation' if coverage == 'partial' else 'complete_observation'
            result.append(MonthBoundary(month, value, partial, status, rows[previous]))
    return tuple(result)
