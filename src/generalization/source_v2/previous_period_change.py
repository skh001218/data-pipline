"""Compare checked additive synthetic amounts for adjacent UTC calendar months."""
from calendar import monthrange
from dataclasses import dataclass, field
from datetime import date, timedelta
from fractions import Fraction
from typing import Literal

from .daily_aggregate_candidate import DailyAggregateCandidate
from .month_window_boundary import period_coverage
from .period_to_date import summarize_synthetic_month_to_date


@dataclass(frozen=True)
class SyntheticMonthChange:
    month_utc: date
    status: Literal['complete', 'previous_outside_observation', 'current_outside_observation',
                    'partial_observation', 'previous_value_out_of_scope']
    current_value: int | None  # Complete monthly amount in minor units only.
    previous_value: int | None
    change_rate: Fraction | None
    partial_period: bool
    missing_days: tuple[date, ...]
    publication_allowed: Literal[False] = field(default=False, init=False)


def compare_synthetic_month_amount(
    daily: DailyAggregateCandidate, *, month_utc: date, observed_from: date, observed_until: date,
) -> SyntheticMonthChange:
    """Compare complete monthly totals within an explicit half-open UTC fixture range."""
    if type(month_utc) is not date or month_utc.day != 1:
        raise ValueError('explicit_utc_month_start_required')
    if type(observed_from) is not date or type(observed_until) is not date or observed_from >= observed_until:
        raise ValueError('invalid_month_observation_range')
    if daily.status != 'ready_offline' or daily.definition_identity is None:
        raise ValueError('daily_candidate_not_ready')
    low, high = observed_from.toordinal(), observed_until.toordinal()

    def read_month(month: date | None) -> tuple[str, int | None, tuple[date, ...]]:
        # Outer bounds must cover the whole calendar month before consulting checked buckets.
        if month is None:
            return 'outside', None, ()
        last = month.replace(day=monthrange(month.year, month.month)[1])
        coverage = period_coverage(month.toordinal(), last.toordinal() + 1, low, high)
        if coverage != 'complete':
            return coverage, None, ()
        rollup = summarize_synthetic_month_to_date(daily, as_of_utc=last)
        if rollup.complete_totals is None:
            return 'partial', None, rollup.missing_days
        return 'complete', rollup.complete_totals[1], ()

    # Use the immediate prior calendar month, not the previous available observation.
    previous = None if month_utc == date.min else (month_utc - timedelta(days=1)).replace(day=1)
    before, prior, prior_gaps = read_month(previous)
    now, current, current_gaps = read_month(month_utc)
    partial = 'partial' in (before, now)
    missing = prior_gaps + current_gaps
    if now == 'outside':
        return SyntheticMonthChange(month_utc, 'current_outside_observation', current, prior, None, partial, missing)
    if before == 'outside':
        return SyntheticMonthChange(month_utc, 'previous_outside_observation', current, prior, None, partial, missing)
    if partial or current is None or prior is None:
        return SyntheticMonthChange(month_utc, 'partial_observation', current, prior, None, partial, missing)
    if prior <= 0:
        return SyntheticMonthChange(month_utc, 'previous_value_out_of_scope', current, prior, None, False, ())
    # Only the admitted positive-baseline rate is computed, without rounding.
    return SyntheticMonthChange(month_utc, 'complete', current, prior, Fraction(current - prior, prior), False, ())
