"""Return monthly distinct counts directly from synthetic UTC-dated rows."""
from collections import Counter
from dataclasses import dataclass
from datetime import date
from itertools import groupby

from ._mart_checks import check_return, collect_checks, require_check
from .grain_decision import decide_grain
from .month_window_boundary import UTCObservationRange, utc_month_start


_REQUIRED_CHECKS = ('monthly_distinct_bound', 'monthly_distinct_raw')


def count_synthetic_monthly_distinct(
    rows: tuple[tuple[date, str], ...],
) -> tuple[tuple[date, int], ...]:
    """Group explicitly supplied UTC dates and nonempty synthetic keys by calendar month."""
    with collect_checks() as seen:
        result = _calculate_monthly_distinct(rows)
        check_return(tuple((month,) for month, _ in result), _REQUIRED_CHECKS, seen)
    return result


def _calculate_monthly_distinct(rows: tuple[tuple[date, str], ...]) -> tuple[tuple[date, int], ...]:
    decision = decide_grain(kind='count_distinct', source='raw', target_grain='month')
    if (decision.status, decision.action) != ('allowed', 'recalculate_raw'):
        raise ValueError('monthly_distinct_raw_recalculation_refused')

    # Deduplicate within the target month, not separately by day. Never emit raw keys.
    keys_by_month: dict[date, set[str]] = {}
    raw_counts: Counter[date] = Counter()
    for utc_day, key in rows:
        month = utc_month_start(utc_day)
        if type(key) is not str or not key:
            raise ValueError('synthetic_distinct_key_required')
        keys_by_month.setdefault(month, set()).add(key)
        raw_counts[month] += 1

    # Compare the computed counts to source multiplicity for each UTC month before returning.
    result = _monthly_counts(keys_by_month)
    require_check('monthly_distinct_bound', all(count <= raw_counts[month] for month, count in result),
                  'monthly_distinct_exceeds_raw_count')

    # Count distinct sorted source pairs independently of the calculator's sets.
    ordered = sorted((day.replace(day=1), key) for day, key in rows)
    unique_pairs = (pair for pair, _ in groupby(ordered))
    expected = tuple((month, sum(1 for _ in group))
                     for month, group in groupby(unique_pairs, key=lambda pair: pair[0]))
    require_check('monthly_distinct_raw', result == expected, 'independent_monthly_distinct_mismatch')
    return result


def _monthly_counts(keys_by_month: dict[date, set[str]]) -> tuple[tuple[date, int], ...]:
    # Preserve the sorted monthly output without exposing its raw keys.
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
    with collect_checks() as seen:
        result = tuple(MonthlyDistinctCoverage(month, count, observation.is_partial(month))
                       for month, count in _calculate_monthly_distinct(rows))
        check_return(tuple((row.month,) for row in result), _REQUIRED_CHECKS, seen)
    return result
