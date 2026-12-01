"""Average checked daily COUNT/SUM over one explicit synthetic UTC window."""
from dataclasses import dataclass, field
from datetime import date
from fractions import Fraction
from typing import Literal

from .daily_aggregate_candidate import DailyAggregateCandidate
from .month_window_boundary import period_coverage


_WINDOW_DAYS = 7  # This fixture path is seven days, not a new configuration default.


@dataclass(frozen=True)
class SyntheticSevenDayAverage:
    window_start: date
    as_of_utc: date
    averages: tuple[Fraction, Fraction] | None  # Daily event count and amount in minor units.
    observed_days: int
    missing_days: tuple[date, ...]
    partial_period: bool
    publication_allowed: Literal[False] = field(default=False, init=False)


def summarize_synthetic_seven_day_average(
    daily: DailyAggregateCandidate, *, as_of_utc: date,
) -> SyntheticSevenDayAverage:
    """Average seven observed calendar buckets; never average a shorter sample."""
    if type(as_of_utc) is not date:
        raise ValueError('explicit_utc_date_required')
    if daily.status != 'ready_offline' or daily.definition_identity is None:
        raise ValueError('daily_candidate_not_ready')
    end = as_of_utc.toordinal() + 1
    start = end - _WINDOW_DAYS
    if start < date.min.toordinal():
        raise ValueError('unrepresentable_seven_day_window')

    # The ordinal range includes the chosen UTC date and does not reset at month end.
    by_day: dict[int, tuple[int, int]] = {}
    for day, count, amount in daily.rows:
        ordinal = date.fromisoformat(day).toordinal()
        if start <= ordinal < end:
            if ordinal in by_day:
                raise ValueError('duplicate_daily_candidate_day')
            by_day[ordinal] = (count, amount)

    # Shared outer-range classification is not evidence for any missing interior day.
    coverage = period_coverage(start, end, min(by_day), max(by_day) + 1) if by_day else 'outside'
    missing = tuple(date.fromordinal(day) for day in range(start, end) if day not in by_day)
    complete = coverage == 'complete' and not missing
    averages = None
    if complete:
        averages = (Fraction(sum(count for count, _ in by_day.values()), _WINDOW_DAYS),
                    Fraction(sum(amount for _, amount in by_day.values()), _WINDOW_DAYS))
    return SyntheticSevenDayAverage(date.fromordinal(start), as_of_utc, averages,
                                    len(by_day), missing, not complete)
