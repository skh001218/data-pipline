"""Verify that an uncommitted CDC batch cannot replace restorable state."""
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
        with pytest.raises(OSError, match='^cdc_local_checkpoint_storage_failed$'):
            session.capture_local(changes[1:])
    assert len(replacements) == 1 and position_file.read_bytes() == saved
    assert state(session) == previous
    reopened = cdc_offline.OfflineCDC.reopen_local(root)
    assert state(reopened) == previous

    # Reopened state can continue, including dedup history and deletion handling.
    final = reopened.capture_local(changes[1:])
    assert final.replay_duplicates == 1
    assert state(cdc_offline.OfflineCDC.reopen_local(root)) == (60, 5, full_cdc(capture, 60))

    # A valid raw version paired with a different checkpoint position fails closed.
    position_file.write_text(json.dumps({'name': final.name, 'position': 61, 'version': final.version},
                                        sort_keys=True, separators=(',', ':')), encoding='utf-8')
    with pytest.raises(OSError, match='^cdc_local_checkpoint_restore_failed$'):
        cdc_offline.OfflineCDC.reopen_local(root)
