"""Exercise the generated SELECT against an isolated SQLite fixture."""
from contextlib import closing
import sqlite3

import pytest

from generalization.source_v2.session_reach import summarize_synthetic_session_reach
from generalization.source_v2.session_reach_sql import generate_synthetic_session_reach_sql


def test_generated_reach_matches_python_and_expected_in_both_event_orders():
    # Each split session has different missing steps; only whole reached every step.
    steps = ("wish'list", 'search', 'checkout')
    events = (
        ('whole', "wish'list"), ('split-b', 'checkout'), ('split-a', 'search'),
        ('whole', 'search'), ('split-a', "wish'list"), ('whole', 'checkout'),
        ('whole', 'checkout'), ('other', 'SEARCH'),
    )
    expected = [
        ('other', 'checkout', False), ('other', 'search', False), ('other', "wish'list", False),
        ('split-a', 'checkout', False), ('split-a', 'search', True), ('split-a', "wish'list", True),
        ('split-b', 'checkout', True), ('split-b', 'search', False), ('split-b', "wish'list", False),
        ('whole', 'checkout', True), ('whole', 'search', True), ('whole', "wish'list", True),
    ]
    model = generate_synthetic_session_reach_sql(steps=steps)
    reversed_steps = generate_synthetic_session_reach_sql(steps=steps[::-1])
    assert model == reversed_steps
    assert model.params == ('checkout', 'search', "wish'list")
    assert all(stage not in model.sql for stage in steps)
    assert model.execution_ready is False

    for label, ordered_events in (('input', events), ('reversed', events[::-1])):
        with closing(sqlite3.connect(':memory:')) as db:
            # Deliberately use NOCASE on the input to test exact action matching.
            db.execute('CREATE TEMP TABLE synthetic_session_events '
                       '(session_key TEXT NOT NULL, action TEXT COLLATE NOCASE NOT NULL)')
            db.executemany('INSERT INTO synthetic_session_events VALUES (?, ?)', ordered_events)
            db.execute('PRAGMA query_only = ON')
            rows = db.execute(model.sql, model.params).fetchall()
        assert all(type(reached) is int and reached in (0, 1) for _, _, reached in rows)
        sql = [(key, step, bool(reached)) for key, step, reached in rows]
        python = [(key, step, reached)
                  for key, row in summarize_synthetic_session_reach(ordered_events, steps=steps).items()
                  for step, reached in row.step_reached.items()]
        assert sql == python == expected
        print(f'{label}: {sql!r}')


def test_generator_reuses_python_step_validation():
    # Both entry points must reject malformed declarations before producing a result.
    for steps, reason in (
        ((), 'synthetic_reach_steps_required'),
        (('search', ''), 'synthetic_reach_steps_required'),
        (('search', 'search'), 'duplicate_synthetic_reach_step'),
    ):
        with pytest.raises(ValueError, match=f'^{reason}$'):
            generate_synthetic_session_reach_sql(steps=steps)
        with pytest.raises(ValueError, match=f'^{reason}$'):
            summarize_synthetic_session_reach((), steps=steps)
