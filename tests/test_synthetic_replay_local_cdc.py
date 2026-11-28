"""Compare the restored file-backed CDC sink to the original replay changes."""
import json

import pytest

from generalization.cdc_offline import OfflineCDC
from generalization.synthetic_replay_cdc import capture_replay_batch
from generalization.synthetic_source_replay import build_synthetic_replay, replay_after
from lake_io import DatasetPolicy, LocalBackend
from lake_io.raw_reader import open_raw_container


def test_replay_into_local_cdc_restores_complete_source_result(tmp_path):
    plan = build_synthetic_replay(T0_us=100, num=2, den=1)
    changes = replay_after(plan)
    table = 'fixture_state'
    root = tmp_path / 'replay-cdc'
    session = OfflineCDC.start_local(root, snapshot={table: []}, checkpoint=0)
    assert changes[0]['due_us'] == changes[1]['due_us']  # Time ties must not collapse positions.
    prefix, token = capture_replay_batch(session, plan, limit=5)
    assert prefix.position == token['seq'] == 5

    session = OfflineCDC.reopen_local(root)
    assert session.checkpoint == 5 and session.applied_count == 5
    assert any(row['key'] == 'fixture-delete-target' for row in session.rows(table))
    with pytest.raises(ValueError, match='^replay_cdc_position_mismatch$'):
        capture_replay_batch(session, plan, checkpoint=dict(token, seq=4))
    final, token = capture_replay_batch(session, plan, checkpoint=token)
    restored = OfflineCDC.reopen_local(root)

    # Independent oracle selects the last original source change for each key.
    latest = [max((row for row in changes if row['key'] == key), key=lambda row: row['seq'])
              for key in sorted({row['key'] for row in changes})]
    expected = [{'key': row['key'], 'value': row['value'], 'data_origin': 'synthetic'}
                for row in latest if row['op'] != 'DELETE']
    assert restored.rows(table) == expected == [
        {'key': 'fixture-customer', 'value': 'fixture-tier-b', 'data_origin': 'synthetic'},
        {'key': 'fixture-order', 'value': 'cancelled', 'data_origin': 'synthetic'},
    ]
    assert restored.checkpoint == final.position == token['seq'] == max(row['seq'] for row in changes)
    assert restored.applied_count == len(changes) == 6

    # Read the confirmed file itself: scheduled time never becomes CDC metadata.
    backend = LocalBackend(root, policy=DatasetPolicy('fault_test', batch_id='c' * 64))
    with open_raw_container(backend, final.name, final.version) as raw:
        persisted = [row for batch in json.load(raw)['batches'] for row in batch['changes']]
    assert [row['lsn'] for row in persisted] == [row['seq'] for row in changes]
    assert all(set(row) == {'lsn', 'table', 'key', 'op', 'after', 'data_origin'} for row in persisted)
    assert capture_replay_batch(restored, plan, checkpoint=token) is None
