"""Calculate affected monthly ratios from independent synthetic raw key snapshots."""
from collections.abc import Mapping
from datetime import date
from fractions import Fraction

from ._mart_checks import check_return, collect_checks, require_check
from .event_refresh_periods import SyntheticEventRefreshPeriods
from .local_daily_ratio import SyntheticMonthlyRatio, refresh_synthetic_monthly_ratio
from .month_window_boundary import utc_month_start
from .monthly_distinct import count_synthetic_monthly_distinct


_RawKeys = tuple[tuple[date, str], ...]


def refresh_synthetic_monthly_distinct_ratio(
    plan: SyntheticEventRefreshPeriods,
    numerator_months: Mapping[date, _RawKeys | None],
    denominator_months: Mapping[date, _RawKeys | None], *,
    proportion: bool,
) -> tuple[SyntheticMonthlyRatio, ...] | None:
    """Use caller-confirmed whole-month snapshots keyed by UTC month start.

    A missing key or None means unavailable; an explicit empty tuple attests
    a whole month with no source rows. Row dates do not prove coverage.
    """
    if plan.status != "ready_offline":
        return None

    # Aggregate each independent snapshot only for confirmed base impact months.
    numerators: dict[date, int | None] = {}
    denominators: dict[date, int | None] = {}
    expected = []
    for period in plan.month_aggregate:
        month = period.start
        raw_numerator = numerator_months.get(month)
        raw_denominator = denominator_months.get(month)
        numerators[month] = _whole_month_distinct(month, raw_numerator)
        denominators[month] = _whole_month_distinct(month, raw_denominator)
        numerator = None if raw_numerator is None else len({key for _, key in raw_numerator})
        denominator = None if raw_denominator is None else len({key for _, key in raw_denominator})
        if numerator is None or denominator is None:
            expected.append(SyntheticMonthlyRatio(month, 'missing_aggregates', numerator, denominator, None))
        elif denominator == 0:
            expected.append(SyntheticMonthlyRatio(month, 'zero_denominator', numerator, denominator, None))
        else:
            expected.append(SyntheticMonthlyRatio(month, 'computed', numerator, denominator,
                                                  Fraction(numerator, denominator)))
    with collect_checks() as seen:
        result = refresh_synthetic_monthly_ratio(plan, numerators, denominators, proportion=proportion)
        if result is None:
            raise ValueError('independent_monthly_distinct_ratio_mismatch')
        require_check('ratio_zero_denominator', all(row.denominator != 0 or row.value is None for row in result),
                      'non_null_zero_denominator')
        required = ('ratio_zero_denominator', 'monthly_distinct_ratio_raw')
        if proportion:
            require_check('ratio_proportion_bound', all(row.value is None or 0 <= row.value <= 1 for row in result),
                          'proportion_out_of_range')
            required += ('ratio_proportion_bound',)
        require_check('monthly_distinct_ratio_raw', result == tuple(expected),
                      'independent_monthly_distinct_ratio_mismatch')
        check_return(tuple((row.month_utc,) for row in result), required, seen)
    return result


def _whole_month_distinct(month: date, rows: _RawKeys | None) -> int | None:
    if rows is None:
        return None
    # Reject misbucketed data rather than filtering it into an apparent complete snapshot.
    if any(utc_month_start(day) != month for day, _key in rows):
        raise ValueError("raw_row_outside_ratio_month")
    counts = count_synthetic_monthly_distinct(rows)
    # The existing calculator emits no group for an explicitly empty snapshot.
    return counts[0][1] if rows else 0
