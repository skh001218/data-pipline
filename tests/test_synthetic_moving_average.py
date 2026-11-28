"""Check exact trailing-day averages with real synthetic daily aggregate candidates."""
from datetime import date, datetime, timezone
from fractions import Fraction

import pytest

from generalization.source_v2.daily_aggregate_candidate import prepare_daily_aggregate
from generalization.source_v2.moving_average import summarize_synthetic_seven_day_average
from test_synthetic_daily_aggregate import SYNTHETIC, _load


def test_seven_day_average_crosses_month_but_refuses_interior_gap():
    config = _load(SYNTHETIC)
    as_of = date(2026, 2, 3)
    # Large neighboring amounts expose either off-by-one; January 30 has a real zero.
    events = (
        ('before', '2026-01-27T23:59:59Z', 1000),
        ('a', '2026-01-28T00:00:00Z', 1),
        ('b', '2026-01-29T00:00:00Z', 2),
        ('zero', '2026-01-30T00:00:00Z', 0),
        ('c', '2026-01-31T23:59:59Z', 4),
        ('d', '2026-02-01T00:00:00Z', 5),
        ('e', '2026-02-02T00:00:00Z', 6),
        ('f', '2026-02-03T00:00:00Z', 1),
        ('g', '2026-02-03T23:59:59Z', 0),
        ('after', '2026-02-04T00:00:00Z', 2000),
    )
    daily = prepare_daily_aggregate(config, 'daily_event_totals', events)
    assert daily.status == 'ready_offline'
    assert ('2026-01-30', 1, 0) in daily.rows
    full = summarize_synthetic_seven_day_average(daily, as_of_utc=as_of)
    assert (full.window_start, full.as_of_utc) == (date(2026, 1, 28), as_of)
    assert full.averages == (Fraction(8, 7), Fraction(19, 7))
    assert (full.observed_days, full.missing_days, full.partial_period, full.publication_allowed) == (7, (), False, False)

    # Removing that one day preserves the span and amount sum, but leaves the window incomplete.
    gapped = prepare_daily_aggregate(config, 'daily_event_totals', tuple(row for row in events if row[0] != 'zero'))
    assert gapped.status == 'ready_offline'
    partial = summarize_synthetic_seven_day_average(gapped, as_of_utc=as_of)
    assert partial.averages is None and partial.partial_period and not partial.publication_allowed
    assert (partial.observed_days, partial.missing_days) == (6, (date(2026, 1, 30),))
    with pytest.raises(ValueError, match='^explicit_utc_date_required$'):
        summarize_synthetic_seven_day_average(daily, as_of_utc=datetime(2026, 2, 3, tzinfo=timezone.utc))
