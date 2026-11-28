"""Annotate existing synthetic monthly aggregates with independent UTC coverage."""
from dataclasses import dataclass
from datetime import date

from .month_window_boundary import inspect_month_windows
from .monthly_numeric import MonthlyNumeric


@dataclass(frozen=True)
class AnnotatedMonthlyAggregates:
    month: date
    distinct_count: int | None
    numeric: MonthlyNumeric | None
    partial_period: bool


def annotate_synthetic_monthly_aggregates(
    distinct: tuple[tuple[date, int], ...], numeric: tuple[MonthlyNumeric, ...], *,
    observed_from: date, observed_until: date,
) -> tuple[AnnotatedMonthlyAggregates, ...]:
    """Attach caller-attested contiguous [start, end) UTC coverage without recalculation."""
    distinct_by_month = dict(distinct)
    numeric_by_month = {row.month: row for row in numeric}
    if len(distinct_by_month) != len(distinct) or len(numeric_by_month) != len(numeric):
        raise ValueError('duplicate_monthly_aggregate')

    # Supply an existing integer value for each output month to the established
    # classifier. Use only its current-month flag, never its comparison fields.
    values = {month: row.minimum for month, row in numeric_by_month.items()}
    values.update(distinct_by_month)
    boundaries = inspect_month_windows(values, observed_from=observed_from, observed_until=observed_until)
    return tuple(AnnotatedMonthlyAggregates(row.month, distinct_by_month.get(row.month),
                                            numeric_by_month.get(row.month), row.partial_period)
                 for row in boundaries)
