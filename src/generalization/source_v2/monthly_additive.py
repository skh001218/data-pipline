"""Roll up only independently checked synthetic UTC daily COUNT/SUM rows."""
from calendar import monthrange
from dataclasses import dataclass, field
from datetime import date
from typing import Literal

from .daily_aggregate_candidate import _DailyRow, _Event, prepare_daily_aggregate
from .grain_decision import decide_grain


@dataclass(frozen=True)
class SyntheticMonthlyAdditive:
    month: date
    event_count: int
    amount_minor_sum: int
    publication_allowed: Literal[False] = field(default=False, init=False)


@dataclass(frozen=True)
class SyntheticMonthlyAdditiveCoverage(SyntheticMonthlyAdditive):
    partial_period: bool


def summarize_synthetic_monthly_additive(
    config, name: str, events: tuple[_Event, ...],
) -> tuple[SyntheticMonthlyAdditive, ...]:
    """Validate raw synthetic events before returning additive monthly totals."""
    return _roll_up(_checked_daily_rows(config, name, events))


def _checked_daily_rows(config, name: str, events: tuple[_Event, ...]) -> tuple[_DailyRow, ...]:
    # Accept raw events only; caller-supplied rows or readiness flags cannot skip the daily oracle.
    daily = prepare_daily_aggregate(config, name, events)
    if daily.status != 'ready_offline':
        raise ValueError(daily.reason or 'daily_candidate_not_ready')

    return daily.rows


def _roll_up(rows: tuple[_DailyRow, ...]) -> tuple[SyntheticMonthlyAdditive, ...]:
    # The validated UTC day buckets align with calendar months; only COUNT and SUM coarsen here.
    for kind in ('count', 'sum'):
        decision = decide_grain(kind=kind, source='lower_aggregate', fine_grain='day',
                                target_grain='month', aligned=True, coarsening=True)
        if (decision.status, decision.action) != ('allowed', 'sum'):
            raise ValueError('monthly_additive_rollup_refused')
    by_month: dict[date, list[tuple[int, int]]] = {}
    for day, count, amount in rows:
        by_month.setdefault(date.fromisoformat(day).replace(day=1), []).append((count, amount))

    # Sum the two measures independently and do not synthesize missing days or months.
    return tuple(SyntheticMonthlyAdditive(month, sum(count for count, _ in rows),
                                          sum(amount for _, amount in rows))
                 for month, rows in sorted(by_month.items()))


def summarize_synthetic_monthly_additive_with_coverage(
    config, name: str, events: tuple[_Event, ...], *, observed_from: date, observed_until: date,
) -> tuple[SyntheticMonthlyAdditiveCoverage, ...]:
    """Annotate totals with caller-attested half-open UTC calendar coverage."""
    if type(observed_from) is not date or type(observed_until) is not date or observed_from >= observed_until:
        raise ValueError('invalid_month_observation_range')

    rows = _checked_daily_rows(config, name, events)
    # The daily oracle proves that these keys represent all source UTC event days.
    if any(not observed_from <= date.fromisoformat(day) < observed_until for day, _, _ in rows):
        raise ValueError('daily_row_outside_observation')

    # Reuse the month-window rule: both half-open month bounds must be covered.
    # Ordinals avoid constructing a date past December 9999.
    low, high = observed_from.toordinal(), observed_until.toordinal()
    result = []
    for row in _roll_up(rows):
        start = row.month.toordinal()
        end = start + monthrange(row.month.year, row.month.month)[1]
        result.append(SyntheticMonthlyAdditiveCoverage(
            row.month, row.event_count, row.amount_minor_sum, not (low <= start and end <= high),
        ))
    return tuple(result)
