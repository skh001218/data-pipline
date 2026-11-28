"""Verify change-derived validity at the existing half-open join boundary."""
from contextlib import closing
from dataclasses import replace
import sqlite3

import pytest

from generalization.source_v2.scd2_commit_history import SyntheticDimensionChange, build_commit_history
from ingest.scd2_lab import as_of_sql


def test_commit_clock_builds_adjacent_versions_for_event_time_join():
    initial = SyntheticDimensionChange('p', 'INSERT', 10, 'old')
    update = SyntheticDimensionChange('p', 'UPDATE', 20, 'new')
    history = build_commit_history(initial, update)
    assert history.validity_clock == 'commit_time' and history.event_clock == 'event_time'
    assert history.commit_time_is_event_time is False and history.execution_ready is False
    assert [(row.value, row.valid_from_us, row.valid_to_us, row.is_current) for row in history.versions] == [
        ('old', 10, 20, False), ('new', 20, None, True),
    ]

    # The same half-open SELECT must switch at the commit, not at the preceding event.
    query = as_of_sql('temp', 'temp', 'b').as_string()
    with closing(sqlite3.connect(':memory:')) as db:
        db.execute('create temp table events (event_id text, product_id text, event_ts integer)')
        db.execute('create temp table dim_product_scd2_b (product_id text, price integer, brand text, '
                   'category_id text, is_deleted integer, valid_from integer, valid_to integer)')
        db.executemany('insert into events values (?, ?, ?)', [('before', 'p', 19), ('exact', 'p', 20)])
        db.executemany('insert into dim_product_scd2_b values (?, NULL, ?, NULL, 0, ?, ?)', [
            (row.key, row.value, row.valid_from_us, row.valid_to_us) for row in history.versions
        ])
        db.execute('pragma query_only = on')
        assert [(row[0], row[3], row[4]) for row in db.execute(query)] == [
            ('before', 10, 20), ('exact', 20, None),
        ]

    # Do not apply ordering or deletion policy where none is established.
    with pytest.raises(ValueError, match='^commit_order_unconfirmed$'):
        build_commit_history(initial, replace(update, commit_us=10))
    with pytest.raises(ValueError, match='^unsupported_dimension_transition$'):
        build_commit_history(initial, replace(update, op='DELETE'))
