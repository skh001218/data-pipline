"""Roll up verified synthetic UTC days without inferring coverage from events."""
from dataclasses import dataclass, field
from datetime import date
from typing import Literal

from .daily_aggregate_candidate import DailyAggregateCandidate
from .grain_decision import decide_grain
from .month_window_boundary import inspect_month_windows, utc_month_start
from .period_to_date import _sum_daily_totals


@dataclass(frozen=True)
class SyntheticMonthlyAdditive:
    month: date
    event_count: int
    amount_minor_sum: int
    partial_period: bool
    publication_allowed: Literal[False] = field(default=False, init=False)


def summarize_synthetic_monthly_additive(
    daily: DailyAggregateCandidate, *, observed_from: date, observed_until: date,
) -> tuple[SyntheticMonthlyAdditive, ...]:
    """Sum supplied buckets inside a caller-attested contiguous UTC [start, end)."""
    if daily.status != 'ready_offline' or daily.definition_identity is None:
        raise ValueError('daily_candidate_not_ready')
    if type(observed_from) is not date or type(observed_until) is not date or observed_from >= observed_until:
        raise ValueError('invalid_month_observation_range')

    # Verified UTC day buckets each belong to exactly one calendar month.
    for kind in ('count', 'sum'):
        decision = decide_grain(kind=kind, source='lower_aggregate', fine_grain='day',
                                target_grain='month', aligned=True, coarsening=True)
        if (decision.status, decision.action) != ('allowed', 'sum'):
            raise ValueError('monthly_additive_rollup_refused')
    by_month: dict[date, list[tuple[int, int]]] = {}
    seen: set[date] = set()
    for day_text, count, amount in daily.rows:
        day = date.fromisoformat(day_text)
        if not observed_from <= day < observed_until:
            raise ValueError('daily_row_outside_observation')
        if day in seen:
            raise ValueError('duplicate_daily_candidate_day')
        seen.add(day)
        by_month.setdefault(utc_month_start(day), []).append((count, amount))

    # Only materialize months with buckets; the attested bounds, not bucket
    # density, decide the partial flag for each returned month.
    totals = {month: _sum_daily_totals(rows) for month, rows in by_month.items()}
    coverage = inspect_month_windows({month: pair[0] for month, pair in totals.items()},
                                     observed_from=observed_from, observed_until=observed_until)
    result = []
    for row in coverage:
        count, amount = totals[row.month]
        result.append(SyntheticMonthlyAdditive(row.month, count, amount, row.partial_period))
    return tuple(result)
