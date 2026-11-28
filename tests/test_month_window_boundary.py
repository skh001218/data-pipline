"""Verify the declared monthly coverage cases without any database or clock."""
from datetime import date

import pytest

from generalization.source_v2.month_window_boundary import MonthBoundary, inspect_month_windows


def test_previous_month_and_partial_coverage_are_not_imputed():
    jan, feb, apr, may = (date(2024, month, 1) for month in (1, 2, 4, 5))
    # February is a fully observed leap-year month. March is covered but has no supplied value.
    rows = inspect_month_windows({may: 7, apr: 0, feb: 20, jan: 5},
                                 observed_from=date(2024, 1, 10), observed_until=date(2024, 5, 15))
    assert rows == (
        MonthBoundary(jan, 5, True, 'outside_observation', None),
        MonthBoundary(feb, 20, False, 'partial_observation', 5),
        MonthBoundary(apr, 0, False, 'missing_observation', None),
        MonthBoundary(may, 7, True, 'complete_observation', 0),
    )
    # An exclusive first day completes the preceding month, and does not admit that next month.
    assert inspect_month_windows({feb: 20}, observed_from=feb, observed_until=date(2024, 3, 1)) == (
        MonthBoundary(feb, 20, False, 'outside_observation', None),)
    with pytest.raises(ValueError, match='^month_outside_observation$'):
        inspect_month_windows({apr: 0}, observed_from=feb, observed_until=apr)
