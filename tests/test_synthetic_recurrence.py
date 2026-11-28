"""Execute one recurrence fixture against the generated SQLite SELECT only."""
from datetime import date, datetime, timezone
import sqlite3

import pytest

from generalization.cli import _load
from generalization.source_v2.recurrence import generate_repurchase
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
    cfg['marts'][2]['within_days'] = [7]
    with pytest.raises(ValueError, match='^unsupported_synthetic_recurrence$'):
        generate_repurchase(cfg, 'repurchase_30d', complete_through=date(2026, 2, 1))
