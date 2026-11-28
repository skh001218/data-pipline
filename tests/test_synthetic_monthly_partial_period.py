"""Verify one observation decorator for existing monthly aggregate outputs."""
from datetime import date
from fractions import Fraction

import pytest

from generalization.source_v2.monthly_distinct import count_synthetic_monthly_distinct
from generalization.source_v2.monthly_numeric import MonthlyNumeric, summarize_synthetic_monthly_numeric
from generalization.source_v2.monthly_partial_period import annotate_synthetic_monthly_aggregates


def test_explicit_coverage_marks_month_without_changing_any_aggregate():
    jan, feb, mar = (date(2026, month, 1) for month in (1, 2, 3))
    early, late = date(2026, 2, 10), date(2026, 2, 12)
    distinct = count_synthetic_monthly_distinct(((early, 'a'), (late, 'a'), (late, 'b')))
    numeric = summarize_synthetic_monthly_numeric(((early, -2), (late, 10), (late, 2)))
    assert distinct == ((feb, 2),)
    assert numeric == (MonthlyNumeric(feb, Fraction(10, 3), -2, 10),)

    # The same event rows have no February 11 event in either case. Coverage is
    # attested separately: neither February 11 nor other quiet dates are imputed.
    for start, end, expected in ((feb, mar, False), (early, date(2026, 2, 20), True)):
        (marked,) = annotate_synthetic_monthly_aggregates(
            distinct, numeric, observed_from=start, observed_until=end,
        )
        assert (marked.month, marked.partial_period) == (feb, expected)
        assert marked.distinct_count == distinct[0][1] and marked.numeric is numeric[0]
    with pytest.raises(ValueError, match='^month_outside_observation$'):
        annotate_synthetic_monthly_aggregates(distinct, numeric, observed_from=jan, observed_until=feb)
