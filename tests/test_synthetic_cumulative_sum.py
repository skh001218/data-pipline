"""Distinguish an explicit-start cumulative total from a calendar-month reset."""
from datetime import date

import pytest

from generalization.source_v2.cumulative_sum import summarize_synthetic_cumulative_sum
from generalization.source_v2.daily_aggregate_candidate import prepare_daily_aggregate
from generalization.source_v2.period_to_date import summarize_synthetic_month_to_date
from test_synthetic_daily_aggregate import SYNTHETIC, _load


def test_cumulative_sum_crosses_month_and_keeps_zero_distinct_from_absence():
    config = _load(SYNTHETIC)
    start, end = date(2026, 1, 30), date(2026, 2, 2)
    # Neighboring rows expose bad bounds; January 31 is an explicitly observed zero amount.
    events = (
        ('before', '2026-01-29T23:59:59Z', 1000),
        ('a', '2026-01-30T00:00:00Z', 10),
        ('zero', '2026-01-31T00:00:00Z', 0),
        ('b', '2026-02-01T00:00:00Z', 7),
        ('c', '2026-02-02T23:59:59Z', -2),
        ('after', '2026-02-03T00:00:00Z', 2000),
    )
    daily = prepare_daily_aggregate(config, 'daily_event_totals', events)
    assert daily.status == 'ready_offline' and ('2026-01-31', 1, 0) in daily.rows
    result = summarize_synthetic_cumulative_sum(daily, start_utc=start, as_of_utc=end)
    assert (result.start_utc, result.as_of_utc) == (start, end)
    assert (result.observed_totals, result.complete_totals, result.missing_day_count) == ((4, 15), (4, 15), 0)
    assert not result.partial_period and not result.publication_allowed
    assert summarize_synthetic_month_to_date(daily, as_of_utc=end).complete_totals == (2, 5)

    # Remove only the zero-amount day; the observed amount holds but completeness must change.
    gapped = prepare_daily_aggregate(config, 'daily_event_totals', tuple(row for row in events if row[0] != 'zero'))
    partial = summarize_synthetic_cumulative_sum(gapped, start_utc=start, as_of_utc=end)
    assert (partial.observed_totals, partial.complete_totals, partial.missing_day_count) == ((3, 15), None, 1)
    assert partial.partial_period and not partial.publication_allowed
    with pytest.raises(ValueError, match='^invalid_explicit_utc_date_range$'):
        summarize_synthetic_cumulative_sum(daily, start_utc=end, as_of_utc=start)
