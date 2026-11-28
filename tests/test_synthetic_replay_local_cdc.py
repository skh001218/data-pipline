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
    initial_capture = capture_replay_batch(session, plan, limit=2)
    assert initial_capture is not None
    prefix, token = initial_capture
    assert prefix.position == token['seq'] == 2

    # Reopen the initial inserts before the simulator replaces their after-images.
    session = OfflineCDC.reopen_local(root)
    assert [(row['key'], row['data_origin']) for row in session.rows(table)] == [
        ('fixture-customer', 'replay'), ('fixture-order', 'replay'),
    ]
    middle_capture = capture_replay_batch(session, plan, limit=3)
    assert middle_capture is not None
    middle, token = middle_capture
    assert middle.position == token['seq'] == 5
    session = OfflineCDC.reopen_local(root)
    assert session.checkpoint == 5 and session.applied_count == 5
    assert any(row['key'] == 'fixture-delete-target' for row in session.rows(table))
    with pytest.raises(ValueError, match='^replay_cdc_position_mismatch$'):
        capture_replay_batch(session, plan, checkpoint=dict(token, seq=4))
    final_capture = capture_replay_batch(session, plan, checkpoint=token)
    assert final_capture is not None
    final, token = final_capture
    restored = OfflineCDC.reopen_local(root)

    # Independent oracle selects the last original source change for each key.
    latest = [max((row for row in changes if row['key'] == key), key=lambda row: row['seq'])
              for key in sorted({row['key'] for row in changes})]
    expected = [{'key': row['key'], 'value': row['value'], 'data_origin': row['data_origin']}
                for row in latest if row['op'] != 'DELETE']
    assert restored.rows(table) == expected == [
        {'key': 'fixture-customer', 'value': 'fixture-tier-b', 'data_origin': 'simulated_change'},
        {'key': 'fixture-order', 'value': 'cancelled', 'data_origin': 'simulated_change'},
    ]
    assert restored.checkpoint == final.position == token['seq'] == max(row['seq'] for row in changes)
    assert restored.applied_count == len(changes) == 6

    # Read the confirmed file itself: scheduled time never becomes CDC metadata.
    backend = LocalBackend(root, policy=DatasetPolicy('fault_test', batch_id='c' * 64))
    with open_raw_container(backend, final.name, final.version) as raw:
        persisted = [row for batch in json.load(raw)['batches'] for row in batch['changes']]
    assert [(row['lsn'], row['op'], row['key'], row['data_origin']) for row in persisted] == [
        (row['seq'], row['op'], row['key'], row['data_origin']) for row in changes
    ]
    assert [row['data_origin'] for row in persisted] == ['replay'] * 2 + ['simulated_change'] * 4
    assert persisted[-1]['after'] is None
    assert all(row['after']['data_origin'] == row['data_origin'] for row in persisted[:-1])
    assert all(set(row) == {'lsn', 'table', 'key', 'op', 'after', 'data_origin'} for row in persisted)
    assert capture_replay_batch(restored, plan, checkpoint=token) is None

    pointer = root / 'checkpoint.json'
    plan_hash = token['schedule_sha256']
    assert isinstance(plan_hash, str)
    # Exact re-delivery still deduplicates; changing only the origin is a conflict.
    duplicate = restored.capture_local([persisted[-1]], replay_plan_sha256=plan_hash)
    assert duplicate.replay_duplicates == 1 and duplicate.position == 6
    saved_pointer = pointer.read_bytes()
    for event, error in (
        (dict(persisted[-1], data_origin='replay'), 'conflicting repeated CDC identity'),
        (dict(persisted[-1], lsn=7, data_origin='real'), 'synthetic INSERT/UPDATE/DELETE required'),
        (dict(persisted[0], lsn=7, data_origin='simulated_change'), 'matching synthetic row required'),
    ):
        with pytest.raises(ValueError, match=error):
            restored.capture_local([event], replay_plan_sha256=plan_hash)
        assert pointer.read_bytes() == saved_pointer
    reopened = OfflineCDC.reopen_local(root)
    assert (reopened.checkpoint, reopened.applied_count, reopened.rows(table)) == (6, 6, expected)
