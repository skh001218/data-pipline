"""Exercise the three statistics together from raw UTC fixture rows."""
from datetime import date
from fractions import Fraction
from statistics import mean

import pytest

from generalization.source_v2.grain_decision import decide_grain
from generalization.source_v2.monthly_numeric import MonthlyNumeric, summarize_synthetic_monthly_numeric


def test_monthly_numeric_uses_rows_not_daily_scalar_aggregates():
    jan1, jan2, feb1 = date(2026, 1, 1), date(2026, 1, 2), date(2026, 2, 1)
    # January 1 has one row and January 2 has two; February cannot affect January's max.
    raw = ((feb1, 99), (jan2, 10), (jan1, -2), (jan2, 2))
    result = summarize_synthetic_monthly_numeric(raw)
    assert result == (MonthlyNumeric(jan1, Fraction(10, 3), -2, 10),
                      MonthlyNumeric(feb1, Fraction(99), 99, 99))
    # Independently compare with the mean of every original January row.
    january_raw_mean = mean(Fraction(value) for day, value in raw if day.month == jan1.month)
    assert result[0].average == january_raw_mean
    daily_means = [Fraction(sum(values), len(values)) for values in ((-2,), (10, 2))]
    assert sum(daily_means) / len(daily_means) == 2 != result[0].average
    print(f'January raw mean={january_raw_mean}; unweighted daily mean={mean(daily_means)}')
    for row in result:
        print(f'{row.month}: mean={row.average}, min={row.minimum}, max={row.maximum}')
    for kind, expected in (('avg', ('refused', 'original_rows_required')),
                           ('min', ('unresolved', 'min_max_rollup_unspecified')),
                           ('max', ('unresolved', 'min_max_rollup_unspecified'))):
        verdict = decide_grain(kind=kind, source='lower_aggregate', fine_grain='day',
                               target_grain='month', aligned=True, coarsening=True)
        assert (verdict.status, verdict.reason) == expected
        print(f'daily {kind}: {verdict.status}/{verdict.reason}')
    # Non-numeric fixture values must not turn into zero or disappear silently.
    with pytest.raises(ValueError, match='^synthetic_integer_value_required$'):
        summarize_synthetic_monthly_numeric(raw + ((jan2, True),))
