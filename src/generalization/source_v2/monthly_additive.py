"""Roll up only independently checked synthetic UTC daily COUNT/SUM rows."""
from dataclasses import dataclass, field
from datetime import date
from typing import Literal

from .daily_aggregate_candidate import _Event, prepare_daily_aggregate
from .grain_decision import decide_grain


@dataclass(frozen=True)
class SyntheticMonthlyAdditive:
    month: date
    event_count: int
    amount_minor_sum: int
    publication_allowed: Literal[False] = field(default=False, init=False)


def summarize_synthetic_monthly_additive(
    config, name: str, events: tuple[_Event, ...],
) -> tuple[SyntheticMonthlyAdditive, ...]:
    """Validate raw synthetic events before returning additive monthly totals."""
    # Accept raw events only; caller-supplied rows or readiness flags cannot skip the daily oracle.
    daily = prepare_daily_aggregate(config, name, events)
    if daily.status != 'ready_offline':
        raise ValueError(daily.reason or 'daily_candidate_not_ready')

    # The validated UTC day buckets align with calendar months; only COUNT and SUM coarsen here.
    for kind in ('count', 'sum'):
        decision = decide_grain(kind=kind, source='lower_aggregate', fine_grain='day',
                                target_grain='month', aligned=True, coarsening=True)
        if (decision.status, decision.action) != ('allowed', 'sum'):
            raise ValueError('monthly_additive_rollup_refused')
    by_month: dict[date, list[tuple[int, int]]] = {}
    for day, count, amount in daily.rows:
        by_month.setdefault(date.fromisoformat(day).replace(day=1), []).append((count, amount))

    # Sum the two measures independently and do not synthesize missing days or months.
    return tuple(SyntheticMonthlyAdditive(month, sum(count for count, _ in rows),
                                          sum(amount for _, amount in rows))
                 for month, rows in sorted(by_month.items()))
