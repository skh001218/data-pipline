"""Roll up only independently checked synthetic UTC daily COUNT/SUM rows."""
from collections import Counter
from dataclasses import dataclass, field
from datetime import date
from typing import Literal

from ._mart_checks import require_check
from .daily_aggregate_candidate import _DailyRow, _Event, prepare_daily_aggregate
from .grain_decision import decide_grain
from .mart_candidate_gate import FailedMartCandidate, gate_candidate_grain
from .month_window_boundary import UTCObservationRange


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
    return _checked_roll_up(_checked_daily_rows(config, name, events), events)


def _checked_daily_rows(config, name: str, events: tuple[_Event, ...]) -> tuple[_DailyRow, ...]:
    # Accept raw events only; caller-supplied rows or readiness flags cannot skip the daily oracle.
    daily = prepare_daily_aggregate(config, name, events, for_monthly_rollup=True)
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


def _checked_roll_up(rows: tuple[_DailyRow, ...], events: tuple[_Event, ...]) -> tuple[SyntheticMonthlyAdditive, ...]:
    # Accumulate the expected measures directly from validated ISO UTC day keys.
    # Do not use the rollup's month buckets or any returned value as an expectation.
    counts: Counter[str] = Counter()
    amounts: Counter[str] = Counter()
    for day, count, amount in rows:
        month = day[:7]
        counts[month] += count
        amounts[month] += amount
    expected = tuple((month + '-01', counts[month], amounts[month]) for month in sorted(counts))
    result = _roll_up(rows)
    actual = tuple((row.month.isoformat(), row.event_count, row.amount_minor_sum) for row in result)
    def compare(_keys):
        require_check('additive_rollup', actual == expected, 'monthly_additive_daily_totals_mismatch')
        raw_counts: Counter[str] = Counter()
        raw_amounts: Counter[str] = Counter()
        for _, timestamp, amount in events:
            month = timestamp[:7] + '-01'
            raw_counts[month] += 1
            raw_amounts[month] += amount
        direct = tuple((month, raw_counts[month], raw_amounts[month]) for month in sorted(raw_counts))
        require_check('monthly_raw', actual == direct, 'monthly_additive_raw_totals_mismatch')
        return result

    checked = gate_candidate_grain(tuple((row.month,) for row in result), on_unique=compare)
    if isinstance(checked, FailedMartCandidate):
        raise ValueError(checked.reason)
    return checked


def summarize_synthetic_monthly_additive_with_coverage(
    config, name: str, events: tuple[_Event, ...], *, observed_from: date, observed_until: date,
) -> tuple[SyntheticMonthlyAdditiveCoverage, ...]:
    """Annotate totals with caller-attested half-open UTC calendar coverage."""
    observation = UTCObservationRange(observed_from, observed_until)
    rows = _checked_daily_rows(config, name, events)
    # Checked daily keys already account for every original UTC event day.
    observation.require_days((date.fromisoformat(day) for day, _, _ in rows),
                             reason='daily_row_outside_observation')
    return tuple(SyntheticMonthlyAdditiveCoverage(
        row.month, row.event_count, row.amount_minor_sum, observation.is_partial(row.month),
    ) for row in _checked_roll_up(rows, events))
