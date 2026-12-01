"""Sum checked synthetic daily buckets across an explicit UTC date range."""
from dataclasses import dataclass, field
from datetime import date
from typing import Literal

from .daily_aggregate_candidate import DailyAggregateCandidate
from .month_window_boundary import period_coverage


_Totals = tuple[int, int]  # Event count, amount in minor units.


@dataclass(frozen=True)
class SyntheticCumulativeSum:
    start_utc: date
    as_of_utc: date
    observed_totals: _Totals | None
    complete_totals: _Totals | None  # Offline absence, not a production SQL NULL policy.
    missing_day_count: int
    partial_period: bool
    publication_allowed: Literal[False] = field(default=False, init=False)


def summarize_synthetic_cumulative_sum(
    daily: DailyAggregateCandidate, *, start_utc: date, as_of_utc: date,
) -> SyntheticCumulativeSum:
    """Return observed and complete totals without month resets or zero imputation."""
    if type(start_utc) is not date or type(as_of_utc) is not date or start_utc > as_of_utc:
        raise ValueError('invalid_explicit_utc_date_range')
    if daily.status != 'ready_offline' or daily.definition_identity is None:
        raise ValueError('daily_candidate_not_ready')

    # Use exclusive ordinal end to include the full chosen date, even at date.max.
    start, end = start_utc.toordinal(), as_of_utc.toordinal() + 1
    dates: set[int] = set()
    count_total = amount_total = 0
    for day, count, amount in daily.rows:
        ordinal = date.fromisoformat(day).toordinal()
        if start <= ordinal < end:
            if ordinal in dates:
                raise ValueError('duplicate_daily_candidate_day')
            dates.add(ordinal)
            count_total += count
            amount_total += amount

    # The outer span alone misses internal gaps. Count unique in-range days instead
    # of materializing a calendar of arbitrary length; an observed zero counts as a day.
    coverage = period_coverage(start, end, min(dates), max(dates) + 1) if dates else 'outside'
    missing = end - start - len(dates)
    complete = coverage == 'complete' and missing == 0
    observed = (count_total, amount_total) if dates else None
    return SyntheticCumulativeSum(start_utc, as_of_utc, observed, observed if complete else None,
                                  missing, not complete)
