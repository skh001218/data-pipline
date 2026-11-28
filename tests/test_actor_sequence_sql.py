"""Execute the generated ordered funnel verbatim on synthetic UTC events."""
from datetime import datetime, timedelta, timezone

import duckdb

from generalization.cli import _load
from generalization.source_v2.actor_sequence import generate_actor_sequence
from test_elp_source_validate import _example


def test_actor_sequence_sql_matches_hand_counted_reach():
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    later = start + timedelta(minutes=1)
    last = later + timedelta(minutes=1)
    # Insert ties out of order: only increasing event IDs can advance an equal-time step.
    events = [
        ('complete', '03', 'order_paid', last),
        ('complete', '01', 'view', start),
        ('complete', '02', 'cart', later),
        ('missing_cart', '01', 'view', start),
        ('missing_cart', '03', 'order_paid', last),
        ('tie_in_order', '03', 'order_paid', start),
        ('tie_in_order', '02', 'cart', start),
        ('tie_in_order', '01', 'view', start),
        ('tie_out_of_order', '02', 'order_paid', start),
        ('tie_out_of_order', '03', 'cart', start),
        ('tie_out_of_order', '01', 'view', start),
    ]
    # Each case has one view; three have a qualifying cart, and only two reach payment.
    expected = [
        ('complete', '01', '02', '03', 'reached'),
        ('missing_cart', '01', None, None, 'not_reached'),
        ('tie_in_order', '01', '02', '03', 'reached'),
        ('tie_out_of_order', '01', '03', None, 'not_reached'),
    ]
    model = generate_actor_sequence(_load(_example()), 'view_to_paid_funnel')
    assert model.execution_ready is False
    with duckdb.connect(':memory:', config={
        'threads': '1', 'enable_external_access': 'false',
        'autoinstall_known_extensions': 'false', 'autoload_known_extensions': 'false',
    }) as db:
        db.execute('create table synthetic_common_events '
                   '(actor_id varchar, event_id varchar, action varchar, event_ts_utc timestamptz)')
        db.executemany('insert into synthetic_common_events values (?, ?, ?, ?)', events)
        # Do not wrap, translate, or sort the SQL; sort fetched rows for comparison only.
        actual = sorted(db.execute(model.sql).fetchall(), key=lambda row: row[0])

    counts = (sum(row[1] is not None for row in actual),
              sum(row[2] is not None for row in actual),
              sum(row[4] == 'reached' for row in actual))
    print(f'view/cart/order_paid expected={(4, 3, 2)} actual={counts}')
    assert actual == expected
    assert counts == (4, 3, 2)
