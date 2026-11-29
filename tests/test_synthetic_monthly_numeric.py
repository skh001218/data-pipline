"""Exercise the three statistics together from raw UTC fixture rows."""
from datetime import date
from fractions import Fraction
from statistics import mean

import pytest

from generalization.source_v2 import monthly_numeric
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


def test_monthly_numeric_rejects_duplicate_result_month_in_both_queries(monkeypatch):
    jan, feb = date(2026, 1, 1), date(2026, 2, 1)
    jan30, jan31 = date(2026, 1, 30), date(2026, 1, 31)
    rows = ((jan30, -2), (jan31, 10), (jan31, 2), (feb, 99))
    bounds = {'observed_from': jan30, 'observed_until': date(2026, 2, 2)}
    covered_query = monthly_numeric.summarize_synthetic_monthly_numeric_with_coverage
    normal = summarize_synthetic_monthly_numeric(rows)
    assert normal == (MonthlyNumeric(jan, Fraction(10, 3), -2, 10), MonthlyNumeric(feb, Fraction(99), 99, 99))
    covered = covered_query(rows, **bounds)
    assert covered == tuple(monthly_numeric.MonthlyNumericCoverage(
        row.month, row.average, row.minimum, row.maximum, True,
    ) for row in normal)
    print(f'normal plain={normal}; coverage={covered}')

    # Duplicate only the January result row; keep the raw inputs and statistics unchanged.
    mutated = (normal[0], *normal)
    monkeypatch.setattr(monthly_numeric, '_monthly_statistics', lambda _buckets: mutated)
    with pytest.raises(ValueError, match='^duplicate_grain_key$') as plain_error:
        summarize_synthetic_monthly_numeric(rows)
    with pytest.raises(ValueError, match='^duplicate_grain_key$') as coverage_error:
        covered_query(rows, **bounds)
    print(f'duplicate months={[row.month.isoformat() for row in mutated]}; '
          f'plain={plain_error.value}; coverage={coverage_error.value}; no monthly result')
