"""Verify that an uncommitted CDC batch cannot replace restorable state."""
from copy import deepcopy
import json

import pytest

from generalization import cdc_offline
from lake_io import DatasetPolicy, LocalBackend
from lake_io.raw_reader import open_raw_container
from test_cdc_offline import capture, full_cdc


def test_cdc_checkpoint_replace_failure_reopens_previous_confirmed_state(tmp_path, capture, monkeypatch):
    root = tmp_path / 'cdc'
    session = cdc_offline.OfflineCDC.start_local(
        root, snapshot={'orders': capture['snapshot']['rows']},
        checkpoint=capture['snapshot']['checkpoint'],
    )
    changes = capture['changes']
    initial = session.capture_local(changes[:2])
    position_file = root / 'checkpoint.json'
    saved = position_file.read_bytes()
    assert json.loads(saved) == {'name': initial.name, 'version': initial.version, 'position': 30}
    previous = (30, 2, full_cdc(capture, 30))

    def state(local):
        return local.checkpoint, local.applied_count, local.rows('orders')

    def confirmed_history(local):
        return tuple(sorted(
            (change for key in ('o1', 'o2', 'o3') for change in local.confirmed_changes('orders', key)),
            key=lambda change: change['lsn'],
        ))

    def original_bytes(local):
        with open_raw_container(local._backend, initial.name, initial.version) as raw:
            return raw.read()

    saved_raw = original_bytes(session)
    # The starting boundary precedes the first delivered change, not just the last one.
    first_batch = json.loads(saved_raw)['batches'][-1]
    assert initial.from_position == first_batch['from_position'] == 10 < first_batch['changes'][0]['lsn']
    assert initial.through_position == initial.position == first_batch['through_position'] == 30

    def assert_previous_confirmation():
        reopened = cdc_offline.OfflineCDC.reopen_local(root)
        assert state(reopened) == previous
        assert confirmed_history(reopened) == tuple(changes[:2])
        assert position_file.read_bytes() == saved
        assert original_bytes(reopened) == saved_raw
        return reopened

    # A conflicting identity after a fresh change may not return a success or confirm a prefix.
    conflicting = deepcopy(changes[2])
    conflicting['after']['amount'] = 999
    with pytest.raises(ValueError, match='^conflicting repeated CDC identity$'):
        session.capture_local(iter([*changes[1:3], conflicting]))
    assert_previous_confirmation()

    # After raw verification, fail just the atomic pointer replacement.
    replacements = []
    def refuse_replace(source, target):
        assert source.parent == target.parent == root and target == position_file
        proposed = json.loads(source.read_bytes())
        assert proposed['position'] == 60 and proposed['version'] != initial.version
        backend = LocalBackend(root, policy=DatasetPolicy('fault_test', batch_id='c' * 64))
        with open_raw_container(backend, proposed['name'], proposed['version']) as raw:
            latest = json.load(raw)['batches'][-1]
        assert latest == {'from_position': 30, 'through_position': 60, 'changes': changes[1:]}
        replacements.append(proposed)
        assert state(session) == previous
        raise OSError('synthetic position replace failure')

    with monkeypatch.context() as fault:
        fault.setattr(cdc_offline.os, 'replace', refuse_replace)
        results = []
        with pytest.raises(OSError, match='^cdc_local_checkpoint_storage_failed$') as failed:
            results.append(session.capture_local(changes[1:]))
    # The exception exposes only a fixed reason and the previous confirmed position.
    assert not results
    assert vars(failed.value) == {'reason': 'cdc_local_checkpoint_storage_failed', 'last_confirmed_position': 30}
    assert failed.value.__cause__ is None and failed.value.__context__ is None
    assert len(replacements) == 1 and position_file.read_bytes() == saved
    assert state(session) == previous
    reopened = assert_previous_confirmation()

    # Reopened state can continue, including dedup history and deletion handling.
    # One-shot input ensures the report counts do not re-consume the caller's iterable.
    final = reopened.capture_local(iter(changes[1:]))
    assert (final.received_changes, final.applied_changes, final.replay_duplicates) == (4, 3, 1)
    restored = cdc_offline.OfflineCDC.reopen_local(root)
    with open_raw_container(restored._backend, final.name, final.version) as raw:
        last_batch = json.load(raw)['batches'][-1]
    assert final.from_position == last_batch['from_position'] == 30
    assert final.through_position == final.position == last_batch['through_position'] == 60
    assert state(restored) == (60, 5, full_cdc(capture, 60))
    assert confirmed_history(restored) == tuple(changes)
    assert restored.applied_count - previous[1] == final.applied_changes

    # A valid raw version paired with a different checkpoint position fails closed.
    position_file.write_text(json.dumps({'name': final.name, 'position': 61, 'version': final.version},
                                        sort_keys=True, separators=(',', ':')), encoding='utf-8')
    with pytest.raises(OSError, match='^cdc_local_checkpoint_restore_failed$'):
        cdc_offline.OfflineCDC.reopen_local(root)
