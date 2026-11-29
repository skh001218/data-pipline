"""Execute one recurrence fixture against the generated SQLite SELECT only."""
from collections import Counter
from datetime import date, datetime, timezone
from fractions import Fraction
import sqlite3

import pytest

from generalization.cli import _load
from generalization.source_v2.aggregate_ratio import AggregateRatio
from generalization.source_v2.recurrence import generate_repurchase, summarize_monthly_repurchase
from test_elp_source_validate import _example


def _epoch(text):
    return int(datetime.fromisoformat(text).replace(tzinfo=timezone.utc).timestamp())


def test_approved_first_payment_recurrence():
    cfg = _load(_example())
    with pytest.raises(ValueError, match='^observation_end_unconfirmed$'):
        generate_repurchase(cfg, 'repurchase_30d')
    model = generate_repurchase(cfg, 'repurchase_30d', complete_through=date(2026, 2, 1))
    assert model.execution_ready is False and model.dialect == 'sqlite'
    assert model.params == (_epoch('2026-02-02T00:00:00'),)
    # The caller attests complete synthetic history through February 1. Extra rows
    # deliberately cover the excluded endpoint, other actors and nonpayment actions.
    fixture = [
        ('exact', 'order_paid', '2026-01-01T00:00:00'),
        ('exact', 'order_paid', '2026-01-31T00:00:00'),  # Included: +30 days exactly.
        ('late', 'order_paid', '2026-01-01T00:00:00'),
        ('late', 'order_paid', '2026-01-31T00:00:01'),
        ('same', 'order_paid', '2026-01-01T00:00:00'),
        ('same', 'order_paid', '2026-01-01T00:00:00'),  # Excluded: exact start time.
        ('same', 'purchase', '2026-01-02T00:00:00'),
        ('short', 'order_paid', '2026-01-03T00:00:00'),
        ('short', 'order_paid', '2026-01-04T00:00:00'),  # Still excluded from denominator.
        ('short', 'order_paid', '2026-02-02T00:00:00'),  # The closed +30d endpoint is unobserved.
        ('outside', 'order_paid', '2026-02-02T00:00:00'),  # Not a start in the covered slice.
    ]
    db = sqlite3.connect(':memory:')
    try:
        db.execute('create temp table synthetic_recurrence_events '
                   '(actor_id text not null, action text not null, event_epoch_s integer not null) strict')
        db.executemany('insert into temp.synthetic_recurrence_events values (?, ?, ?)',
                       [(a, action, _epoch(at)) for a, action, at in fixture])
        db.execute('pragma query_only = on')
        rows = db.execute(model.sql, model.params).fetchall()
    finally:
        db.close()
    assert rows == [
        ('exact', '2026-01', 1, 1, 'repeated'),
        ('late', '2026-01', 1, 0, 'not_repeated'),
        ('same', '2026-01', 1, 0, 'not_repeated'),
        ('short', '2026-01', 0, None, 'observation_insufficient'),
    ]
    # Group the existing customer-level rows, not the number of payment events.
    eligible_by_month: Counter[str] = Counter()
    repeated_by_month: Counter[str] = Counter()
    for _, cohort_month, eligible, repeated, _ in rows:
        eligible_by_month[cohort_month] += eligible
        repeated_by_month[cohort_month] += int(repeated == 1)
    # The short-history customer has a repeat payment but contributes to neither count.
    assert dict(eligible_by_month) == {'2026-01': 3}
    assert dict(repeated_by_month) == {'2026-01': 1}
    # Compare the callable result to the independent monthly fixture oracle.
    assert summarize_monthly_repurchase(rows) == ((
        '2026-01', AggregateRatio(repeated_by_month['2026-01'], eligible_by_month['2026-01'], Fraction(1, 3)),
    ),)
    # Reuse the existing insufficient customer row to exercise a zero denominator.
    short_rows = [row for row in rows if row[0] == 'short']
    assert summarize_monthly_repurchase(short_rows) == (('2026-01', AggregateRatio(0, 0, None)),)
    with pytest.raises(ValueError, match='^duplicate_recurrence_customer$'):
        summarize_monthly_repurchase([rows[0], rows[0]])
    with pytest.raises(ValueError, match='^invalid_recurrence_outcome$'):
        summarize_monthly_repurchase([('short', '2026-01', 0, 1, 'observation_insufficient')])
    cfg['marts'][2]['within_days'] = [7]
    with pytest.raises(ValueError, match='^unsupported_synthetic_recurrence$'):
        generate_repurchase(cfg, 'repurchase_30d', complete_through=date(2026, 2, 1))
