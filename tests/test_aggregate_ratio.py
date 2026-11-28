"""Check exact division of two independently calculated synthetic aggregates."""
from fractions import Fraction

import pytest

from generalization.source_v2.aggregate_ratio import AggregateRatio, divide_aggregates


def test_independent_same_grain_totals_and_opt_in_proportion_check():
    # Two independent inputs for one grain, never a mean of row-level ratios.
    numerator = sum((1, 1))
    denominator = sum((1, 2, 3))
    assert divide_aggregates(numerator, denominator, proportion=True) == AggregateRatio(2, 6, Fraction(1, 3))
    assert divide_aggregates(2, 0, proportion=True) == AggregateRatio(2, 0, None)
    for n in (0, 6):
        assert divide_aggregates(n, 6, proportion=True).value == Fraction(n, 6)
    for n in (-1, 7):
        assert divide_aggregates(n, 6, proportion=False).value == Fraction(n, 6)
        with pytest.raises(ValueError, match='^proportion_out_of_range$'):
            divide_aggregates(n, 6, proportion=True)
    with pytest.raises(ValueError, match='^invalid_ratio_aggregates$'):
        divide_aggregates(2, 6, proportion=None)
