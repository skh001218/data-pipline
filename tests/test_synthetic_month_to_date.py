"""Verify the month prefix using real checked daily COUNT/SUM outputs."""
from datetime import date, datetime, timezone

import pytest

from generalization.source_v2.daily_aggregate_candidate import prepare_daily_aggregate
from generalization.source_v2.period_to_date import summarize_synthetic_month_to_date
from test_synthetic_daily_aggregate import SYNTHETIC, _load


def test_month_prefix_keeps_observation_separate_from_complete_total():
    # Reuse the daily fixture's signed amounts and midnight boundary, adding a gap and a new month.
    events = (
        ('a', '2026-01-01T00:00:00Z', 125),
        ('b', '2026-01-01T23:59:59Z', -25),
        ('c', '2026-01-02T00:00:00Z', 10),
        ('d', '2026-01-04T00:00:00Z', 0),
        ('e', '2026-02-01T00:00:00Z', 7),
    )
    config = _load(SYNTHETIC)
    daily = prepare_daily_aggregate(config, 'daily_event_totals', events)
    assert daily.status == 'ready_offline'
    # Explicit expected totals: the future day and the next month never enter January 2.
    complete = summarize_synthetic_month_to_date(daily, as_of_utc=date(2026, 1, 2))
    assert (complete.month_start, complete.as_of_utc) == (date(2026, 1, 1), date(2026, 1, 2))
    assert (complete.observed_totals, complete.complete_totals, complete.partial_period, complete.missing_days) == (
        (3, 110), (3, 110), False, (),
    )
    incomplete = summarize_synthetic_month_to_date(daily, as_of_utc=date(2026, 1, 4))
    assert (incomplete.observed_totals, incomplete.complete_totals, incomplete.partial_period, incomplete.missing_days) == (
        (4, 110), None, True, (date(2026, 1, 3),),
    )
    restart = summarize_synthetic_month_to_date(daily, as_of_utc=date(2026, 2, 1))
    assert (restart.observed_totals, restart.complete_totals, restart.partial_period) == ((1, 7), (1, 7), False)
    empty = summarize_synthetic_month_to_date(daily, as_of_utc=date(2026, 3, 1))
    assert empty.observed_totals is empty.complete_totals is None and empty.partial_period
    assert empty.missing_days == (date(2026, 3, 1),)
    assert all(not row.publication_allowed for row in (complete, incomplete, restart, empty))
    with pytest.raises(ValueError, match='^explicit_utc_date_required$'):
        summarize_synthetic_month_to_date(daily, as_of_utc=datetime(2026, 1, 2, tzinfo=timezone.utc))
    failed = prepare_daily_aggregate(config, 'daily_event_totals', events + events[:1])
    with pytest.raises(ValueError, match='^daily_candidate_not_ready$'):
        summarize_synthetic_month_to_date(failed, as_of_utc=date(2026, 1, 2))
