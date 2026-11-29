"""Return exact monthly average, minimum and maximum from synthetic raw rows."""
from dataclasses import dataclass
from datetime import date
from fractions import Fraction

from .grain_decision import decide_grain
from .mart_candidate_gate import FailedMartCandidate, gate_candidate_grain
from .month_window_boundary import UTCObservationRange, utc_month_start


@dataclass(frozen=True)
class MonthlyNumeric:
    month: date
    average: Fraction
    minimum: int
    maximum: int


def summarize_synthetic_monthly_numeric(
    rows: tuple[tuple[date, int], ...],
) -> tuple[MonthlyNumeric, ...]:
    """Accept explicit UTC days and integer fixture values, not daily summaries."""
    for kind in ('avg', 'min', 'max'):
        decision = decide_grain(kind=kind, source='raw', target_grain='month')
        if (decision.status, decision.action) != ('allowed', 'recalculate_raw'):
            raise ValueError('monthly_numeric_raw_recalculation_refused')

    # All three statistics share these raw buckets; no day-level averaging or rounding.
    values_by_month: dict[date, list[int]] = {}
    for utc_day, value in rows:
        month = utc_month_start(utc_day)
        if type(value) is not int:
            raise ValueError('synthetic_integer_value_required')
        values_by_month.setdefault(month, []).append(value)
    result = _monthly_statistics(values_by_month)
    # Both public queries share this output-grain check before returning any rows.
    verdict = gate_candidate_grain(
        tuple((row.month.isoformat(),) for row in result), on_unique=lambda _keys: result,
    )
    if isinstance(verdict, FailedMartCandidate):
        raise ValueError(verdict.reason)
    return verdict


def _monthly_statistics(values_by_month: dict[date, list[int]]) -> tuple[MonthlyNumeric, ...]:
    # Materialize the existing exact statistics and order before checking the result keys.
    return tuple(MonthlyNumeric(month, Fraction(sum(values), len(values)), min(values), max(values))
                 for month, values in sorted(values_by_month.items()))


@dataclass(frozen=True)
class MonthlyNumericCoverage(MonthlyNumeric):
    partial_period: bool


def summarize_synthetic_monthly_numeric_with_coverage(
    rows: tuple[tuple[date, int], ...], *, observed_from: date, observed_until: date,
) -> tuple[MonthlyNumericCoverage, ...]:
    """Check the source days, then annotate the unchanged raw numeric calculation."""
    observation = UTCObservationRange(observed_from, observed_until)
    observation.require_days((day for day, _ in rows), reason='raw_row_outside_observation')
    return tuple(MonthlyNumericCoverage(row.month, row.average, row.minimum, row.maximum,
                                        observation.is_partial(row.month))
                 for row in summarize_synthetic_monthly_numeric(rows))
