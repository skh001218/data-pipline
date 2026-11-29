"""Check UTC coverage without changing the source rows or their monthly values."""
from datetime import date
from fractions import Fraction

import pytest

from generalization.source_v2.monthly_distinct import count_synthetic_monthly_distinct_with_coverage
from generalization.source_v2.monthly_numeric import summarize_synthetic_monthly_numeric_with_coverage


_JAN = date(2026, 1, 1)
_FEB = date(2026, 2, 1)
_MAR = date(2026, 3, 1)
_JAN30 = date(2026, 1, 30)
_JAN31 = date(2026, 1, 31)
_KEYS = ((_JAN30, 'a'), (_JAN31, 'a'), (_JAN31, 'b'), (_FEB, 'a'))
_NUMBERS = ((_JAN30, -2), (_JAN31, 10), (_JAN31, 2), (_FEB, 99))


def test_same_raw_rows_keep_all_values_under_full_and_partial_coverage():
    # The partial range starts exactly on the first source day; it is inclusive.
    for label, start, end, flags in (
        ('full', _JAN, _MAR, [False, False]),
        ('partial', _JAN30, date(2026, 2, 2), [True, True]),
    ):
        distinct = count_synthetic_monthly_distinct_with_coverage(_KEYS, observed_from=start, observed_until=end)
        numeric = summarize_synthetic_monthly_numeric_with_coverage(_NUMBERS, observed_from=start, observed_until=end)
        counts = [(row.month, row.distinct_count) for row in distinct]
        stats = [(row.month, row.average, row.minimum, row.maximum) for row in numeric]
        assert counts == [(_JAN, 2), (_FEB, 1)]
        assert stats == [(_JAN, Fraction(10, 3), -2, 10), (_FEB, Fraction(99), 99, 99)]
        assert [row.partial_period for row in distinct] == [row.partial_period for row in numeric] == flags
        print(f'{label}: distinct={[(m.isoformat(), n) for m, n in counts]}; '
              f'numeric={[(m.isoformat(), str(a), lo, hi) for m, a, lo, hi in stats]}; partial_period={flags}')


@pytest.mark.parametrize(('start', 'end'), [(_JAN31, _MAR), (_JAN, _JAN31)])
def test_outside_source_days_reject_both_monthly_results(start, end):
    # Both bad ranges still overlap January, so checking only output month keys is insufficient.
    for label, calculation, rows in (
        ('distinct', count_synthetic_monthly_distinct_with_coverage, _KEYS),
        ('numeric', summarize_synthetic_monthly_numeric_with_coverage, _NUMBERS),
    ):
        with pytest.raises(ValueError, match='^raw_row_outside_observation$') as error:
            calculation(rows, observed_from=start, observed_until=end)
        print(f'{label} [{start}, {end}): {error.value}; no monthly result')
