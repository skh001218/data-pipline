"""Execute the generated ordered funnel verbatim on synthetic UTC events."""
from datetime import datetime, timedelta, timezone

import duckdb
from jinja2 import Environment, StrictUndefined

from generalization.cli import _load
from generalization.source_v2.actor_sequence import generate_actor_sequence
from test_elp_source_validate import ROOT, _example


def _run_reach_check(cases):
    # Reuse the dbt predicate verbatim; only bind ref() to an in-memory fixture.
    path = ROOT / 'dbt/stage2/tests/mart_funnel_ordered_monotonic.sql'
    query = Environment(undefined=StrictUndefined).from_string(path.read_text(encoding='utf-8')).render(
        config=lambda **_: '', ref={'mart_funnel_ordered': 'synthetic_stage_reach'}.__getitem__,
    )
    with duckdb.connect(':memory:', config={
        'threads': '1', 'enable_external_access': 'false',
        'autoinstall_known_extensions': 'false', 'autoload_known_extensions': 'false',
    }) as db:
        # Session-mart columns are fixture adapters only, not the actor funnel's grain.
        db.execute('create table synthetic_stage_reach ('
                   'session_start_date date, category_key varchar, session_scope varchar, '
                   'view_reach bigint, cart_reach bigint, purchase_reach bigint)')
        db.executemany("insert into synthetic_stage_reach values (date '2026-01-01', ?, 'synthetic', ?, ?, ?)",
                       [(label, *counts) for label, counts in cases])
        return [(label, view, cart, paid) for _, label, _, view, cart, paid in db.execute(query).fetchall()]


def _run_generated_funnel(events):
    # Share only the isolated SQL execution setup, not the test expectations.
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
        return sorted(db.execute(model.sql).fetchall(), key=lambda row: row[0])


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
    actual = _run_generated_funnel(events)

    counts = (sum(row[1] is not None for row in actual),
              sum(row[2] is not None for row in actual),
              sum(row[4] == 'reached' for row in actual))
    print(f'view/cart/order_paid expected={(4, 3, 2)} actual={counts}')
    assert actual == expected
    assert counts == (4, 3, 2)

    # Check the observed counts, an equality case, and a deliberately inflated paid count together.
    cases = [('observed', counts), ('equal', (4, 4, 4)), ('inflated_paid', (4, 3, 4))]
    violations = _run_reach_check(cases)
    print(f'dbt monotonic check: inputs={cases}, violations={violations}')
    assert violations == [('inflated_paid', 4, 3, 4)]



def test_actor_sequence_sql_observes_168_hour_boundary():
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

    actual = _run_generated_funnel(events)
    # Record the current HOLD at equality without giving it a business interpretation.
    expected = sorted((actor, '01', '02', '03', status) for actor, _, status in cases)
    print(f'{duckdb.__version__}: boundary={boundary.isoformat()} actual={actual}')
    assert actual == expected
