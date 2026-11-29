"""Return exact monthly average, minimum and maximum from synthetic raw rows."""
from dataclasses import dataclass
from datetime import date
from fractions import Fraction

from .grain_decision import decide_grain
from .month_window_boundary import utc_month_start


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
    return tuple(MonthlyNumeric(month, Fraction(sum(values), len(values)), min(values), max(values))
                 for month, values in sorted(values_by_month.items()))
