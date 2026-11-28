"""Compare a monthly daily-rollup to an independent raw-event oracle."""
from collections import Counter
from datetime import date

import pytest

from generalization.source_v2.daily_aggregate_candidate import prepare_daily_aggregate
from generalization.source_v2.monthly_additive import summarize_synthetic_monthly_additive
from test_synthetic_daily_aggregate import SYNTHETIC, _load


def test_daily_rollup_matches_raw_months_and_uses_only_attested_coverage():
    events = (
        ('a', '2026-01-31T23:59:58Z', 125),
        ('b', '2026-01-31T23:59:59Z', -25),
        ('c', '2026-02-01T00:00:00Z', 10),
        ('d', '2026-02-03T00:00:00Z', -10),
    )
    daily = prepare_daily_aggregate(_load(SYNTHETIC), 'daily_event_totals', events)
    assert daily.status == 'ready_offline'
    # Count and sum directly from raw rows, without using any generated daily rows.
    counts, amounts = Counter(), Counter()
    for _, ts, amount in events:
        counts[ts[:7]] += 1
        amounts[ts[:7]] += amount
    jan31, feb1, mar1 = date(2026, 1, 31), date(2026, 2, 1), date(2026, 3, 1)
    actual = summarize_synthetic_monthly_additive(daily, observed_from=jan31, observed_until=mar1)
    assert [(row.month.isoformat()[:7], row.event_count, row.amount_minor_sum) for row in actual] == [
        (month, counts[month], amounts[month]) for month in sorted(counts)
    ] == [('2026-01', 2, 100), ('2026-02', 2, 0)]
    # February 2 has no event; full attested February coverage still stays complete.
    assert [(row.month, row.partial_period) for row in actual] == [(date(2026, 1, 1), True), (feb1, False)]
    assert all(not row.publication_allowed for row in actual)
    with pytest.raises(ValueError, match='^daily_row_outside_observation$'):
        summarize_synthetic_monthly_additive(daily, observed_from=feb1, observed_until=mar1)
