"""Return monthly distinct counts directly from synthetic UTC-dated rows."""
from dataclasses import dataclass
from datetime import date

from .grain_decision import decide_grain
from .month_window_boundary import UTCObservationRange


def count_synthetic_monthly_distinct(
    rows: tuple[tuple[date, str], ...],
) -> tuple[tuple[date, int], ...]:
    """Group explicitly supplied UTC dates and nonempty synthetic keys by calendar month."""
    decision = decide_grain(kind='count_distinct', source='raw', target_grain='month')
    if (decision.status, decision.action) != ('allowed', 'recalculate_raw'):
        raise ValueError('monthly_distinct_raw_recalculation_refused')

    # Deduplicate within the target month, not separately by day. Never emit raw keys.
    keys_by_month: dict[date, set[str]] = {}
    for utc_day, key in rows:
        if type(utc_day) is not date:
            raise ValueError('synthetic_utc_day_required')
        if type(key) is not str or not key:
            raise ValueError('synthetic_distinct_key_required')
        keys_by_month.setdefault(utc_day.replace(day=1), set()).add(key)
    return tuple((month, len(keys)) for month, keys in sorted(keys_by_month.items()))


@dataclass(frozen=True)
class MonthlyDistinctCoverage:
    month: date
    distinct_count: int
    partial_period: bool


def count_synthetic_monthly_distinct_with_coverage(
    rows: tuple[tuple[date, str], ...], *, observed_from: date, observed_until: date,
) -> tuple[MonthlyDistinctCoverage, ...]:
    """Check the source days, then annotate the unchanged raw distinct calculation."""
    observation = UTCObservationRange(observed_from, observed_until)
    observation.require_days((day for day, _ in rows), reason='raw_row_outside_observation')
    return tuple(MonthlyDistinctCoverage(month, count, observation.is_partial(month))
                 for month, count in count_synthetic_monthly_distinct(rows))
