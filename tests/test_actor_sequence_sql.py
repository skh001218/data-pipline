"""Execute the generated ordered funnel verbatim on synthetic UTC events."""
from datetime import datetime, timedelta, timezone

import duckdb

from generalization.cli import _load
from generalization.source_v2.actor_sequence import generate_actor_sequence
from test_elp_source_validate import _example


def _generate_model():
    # All three SQL artifacts come from the same validated actor-funnel declaration.
    return generate_actor_sequence(_load(_example()), 'view_to_paid_funnel')


def test_generated_reach_check_rejects_increasing_counts():
    model = _generate_model()
    # Inject invalid counts here only: coherent per-actor rows cannot produce them.
    counts = [(4, 4, 4), (4, 3, 4), (4, 5, 5)]
    with duckdb.connect(':memory:', config={
        'threads': '1', 'enable_external_access': 'false',
        'autoinstall_known_extensions': 'false', 'autoload_known_extensions': 'false',
    }) as db:
        # Supply actor reach totals, not session or category rows from the legacy mart.
        db.execute('create table synthetic_actor_stage_reach ('
                   'view_reach bigint not null, cart_reach bigint not null, order_paid_reach bigint not null)')
        db.executemany('insert into synthetic_actor_stage_reach values (?, ?, ?)', counts)
        assert sorted(db.execute(model.reach_check_sql).fetchall()) == [(4, 3, 4), (4, 5, 5)]


def _run_generated_funnel(model, events, *, duplicate_actor=None):
    # Share only the isolated SQL execution setup, not the test expectations.
    assert model.execution_ready is False
    with duckdb.connect(':memory:', config={
        'threads': '1', 'enable_external_access': 'false',
        'autoinstall_known_extensions': 'false', 'autoload_known_extensions': 'false',
    }) as db:
        db.execute('create table synthetic_common_events '
                   '(actor_id varchar, event_id varchar, action varchar, event_ts_utc timestamptz)')
        db.executemany('insert into synthetic_common_events values (?, ?, ?, ?)', events)
        # Materialize the unmodified generated SELECT; no counts cross into DuckDB from Python.
        db.sql(model.sql).create('synthetic_actor_sequence_result')
        # Materialize generated totals directly under the generated check's input name.
        db.sql(model.stage_reach_sql).create('synthetic_actor_stage_reach')
        violations = db.execute(model.reach_check_sql).fetchall()
        counts = db.table('synthetic_actor_stage_reach').fetchall()
        rows = db.table('synthetic_actor_sequence_result').order('actor_id').fetchall()
        duplicates = db.execute(model.actor_grain_check_sql).fetchall()
        repeated = None
        if duplicate_actor is not None:
            # Duplicate a materialized output row, not an input event the funnel would deduplicate.
            db.execute('insert into synthetic_actor_sequence_result '
                       'select * from synthetic_actor_sequence_result where actor_id = ?', [duplicate_actor])
            repeated = db.execute(model.actor_grain_check_sql).fetchall()
        return rows, counts, violations, duplicates, repeated


def test_actor_sequence_sql_matches_hand_counted_reach():
    model = _generate_model()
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
    actual, counts, violations, duplicates, repeated = _run_generated_funnel(
        model, events, duplicate_actor='complete',
    )
    print(f'event-only pipeline: counts={counts}, violations={violations}; '
          f'actor grain normal={duplicates}, after duplicate={repeated}')
    assert duplicates == []
    assert repeated == [('complete', 2)]
    assert actual == expected
    assert counts == [(4, 3, 2)]
    assert violations == []


def test_actor_sequence_sql_observes_168_hour_boundary():
    model = _generate_model()
    # TIMESTAMPTZ has microsecond precision in DuckDB; all inputs are UTC instants.
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    cart = start + timedelta(minutes=1)
    boundary = start + timedelta(hours=168)
    tick = timedelta(microseconds=1)
    cases = [
        ('before', boundary - tick, 'reached'),
        ('exact', boundary, 'boundary_unconfirmed'),
        ('after', boundary + tick, 'outside_window'),
    ]
    events = []
    for actor, paid, _ in cases:
        # The actors are independent; their view, cart, and event IDs are identical.
        events.extend([(actor, '01', 'view', start), (actor, '02', 'cart', cart),
                       (actor, '03', 'order_paid', paid)])

    actual, counts, violations, duplicates, _ = _run_generated_funnel(model, events)
    assert duplicates == []
    # Record the current HOLD at equality without giving it a business interpretation.
    expected = sorted((actor, '01', '02', '03', status) for actor, _, status in cases)
    print(f'{duckdb.__version__}: boundary={boundary.isoformat()} actual={actual} counts={counts}')
    assert actual == expected
    # Only the actor immediately before the boundary contributes to paid reach.
    assert counts == [(3, 3, 1)]
    assert violations == []
