"""Run the generated no-join rank SELECT on one synthetic input."""
import sqlite3

import pytest

from generalization.cli import _load
from generalization.source_v2.object_rank import generate_object_rank


SYNTHETIC = b"""
contract_version: 2
source_id: synthetic_object_rank
connection: {kind: postgres, secret_ref: FIXTURE_UNUSED, read_from: replica_or_cdc}
tables:
  synthetic_rank_events:
    role: event_stream
    key: event_id
    time: event_ts_utc
    capture: cdc
    mapping: {object_id: object_id}
marts:
  - name: top_objects
    op: rank
    measure: event_count
    by: [synthetic_rank_events.object_id]
    top_n: 2
"""


def test_rank_ties_and_top_n():
    cfg = _load(SYNTHETIC)
    model = generate_object_rank(cfg, 'top_objects')
    assert model.params == (2,) and model.execution_ready is False
    db = sqlite3.connect(':memory:')
    try:
        db.execute('create temp table synthetic_rank_events (event_id text primary key not null, '
                   'object_id text not null) strict')
        # Insert b ahead of a so fixture order cannot accidentally satisfy the tie rule.
        db.executemany('insert into temp.synthetic_rank_events values (?, ?)', [
            ('01', 'b'), ('02', 'b'), ('03', 'a'), ('04', 'a'),
            ('05', 'c'), ('06', 'c'), ('07', 'c'),
        ])
        db.execute('pragma query_only = on')
        assert db.execute(model.sql, model.params).fetchall() == [('c', 3, 1), ('a', 2, 2)]
        cfg['marts'][0]['top_n'] = 4
        larger = generate_object_rank(cfg, 'top_objects')
        assert larger.sql == model.sql and larger.params == (4,)
        assert db.execute(larger.sql, larger.params).fetchall() == [('c', 3, 1), ('a', 2, 2), ('b', 2, 3)]
    finally:
        db.close()
    cfg['marts'][0]['top_n'] = 0
    with pytest.raises(ValueError, match='^invalid_synthetic_top_n$'):
        generate_object_rank(cfg, 'top_objects')
    cfg['marts'][0].update(top_n=2, within=['synthetic_rank_events.object_id'])
    with pytest.raises(ValueError, match='^invalid_rank_configuration$'):
        generate_object_rank(cfg, 'top_objects')
