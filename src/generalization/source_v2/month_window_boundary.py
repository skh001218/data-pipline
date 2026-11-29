"""UTC calendar month key for synthetic raw rows."""
from calendar import monthrange
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date
from typing import Literal


def utc_month_start(utc_day: date) -> date:
    """Return the month key for a caller-supplied UTC calendar day, not an instant."""
    if type(utc_day) is not date:
        raise ValueError('synthetic_utc_day_required')
    return utc_day.replace(day=1)


@dataclass(frozen=True)
class UTCObservationRange:
    """Caller-attested UTC calendar dates in [start, end)."""
    start: date
    end: date

    def __post_init__(self) -> None:
        if type(self.start) is not date or type(self.end) is not date or self.start >= self.end:
            raise ValueError('invalid_month_observation_range')

    def require_days(self, days: Iterable[date], *, reason: str) -> None:
        # Reject any source day outside the range; never trim the inputs.
        for day in days:
            if type(day) is not date:
                raise ValueError('synthetic_utc_day_required')
            if not self.start <= day < self.end:
                raise ValueError(reason)

    def is_partial(self, month: date) -> bool:
        # Ordinals preserve the exclusive end without constructing a date beyond year 9999.
        start = month.toordinal()
        end = start + monthrange(month.year, month.month)[1]
        return not (self.start.toordinal() <= start and end <= self.end.toordinal())


def period_coverage(start: int, end: int, low: int, high: int) -> Literal['outside', 'partial', 'complete']:
    """Classify half-open bounds by ordinal; this does not attest interior days."""
    if end <= low or high <= start:
        return 'outside'
    return 'complete' if low <= start and end <= high else 'partial'
