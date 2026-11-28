"""Roll up checked synthetic UTC day totals for one explicitly requested month prefix."""
from collections.abc import Collection
from dataclasses import dataclass, field
from datetime import date
from typing import Literal

from .daily_aggregate_candidate import DailyAggregateCandidate
from .month_window_boundary import period_coverage, utc_month_start


_Totals = tuple[int, int]  # Event count, amount in minor units.


def _sum_daily_totals(totals: Collection[_Totals]) -> _Totals:
    """Combine existing daily count and amount buckets without filling days."""
    return sum(count for count, _ in totals), sum(amount for _, amount in totals)


@dataclass(frozen=True)
class SyntheticMonthToDate:
    month_start: date
    as_of_utc: date
    observed_totals: _Totals | None
    complete_totals: _Totals | None  # Offline absence marker; no production SQL NULL contract.
    partial_period: bool
    missing_days: tuple[date, ...]
    publication_allowed: Literal[False] = field(default=False, init=False)


def summarize_synthetic_month_to_date(
    daily: DailyAggregateCandidate, *, as_of_utc: date,
) -> SyntheticMonthToDate:
    """Sum only present daily rows from UTC month start through the explicit date."""
    if type(as_of_utc) is not date:
        raise ValueError('explicit_utc_date_required')
    if daily.status != 'ready_offline' or daily.definition_identity is None:
        raise ValueError('daily_candidate_not_ready')

    month_start = utc_month_start(as_of_utc)
    start, end = month_start.toordinal(), as_of_utc.toordinal() + 1
    by_day: dict[int, _Totals] = {}
    for day, count, amount in daily.rows:
        ordinal = date.fromisoformat(day).toordinal()
        if start <= ordinal < end:
            if ordinal in by_day:
                raise ValueError('duplicate_daily_candidate_day')
            by_day[ordinal] = (count, amount)

    # Outer bounds alone can look complete even when a day inside the range is absent.
    coverage = period_coverage(start, end, min(by_day), max(by_day) + 1) if by_day else 'outside'
    missing = tuple(date.fromordinal(day) for day in range(start, end) if day not in by_day)
    observed = _sum_daily_totals(by_day.values()) if by_day else None
    complete = coverage == 'complete' and not missing
    return SyntheticMonthToDate(month_start, as_of_utc, observed, observed if complete else None,
                                not complete, missing)
