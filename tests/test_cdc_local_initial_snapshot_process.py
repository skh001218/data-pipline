"""Reopen only confirmed starting snapshots, without sharing parent state."""
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from generalization import cdc_offline
from generalization.synthetic_replay_cdc import capture_replay_batch
from generalization.synthetic_source_replay import build_synthetic_replay
from lake_io import DatasetPolicy, LocalBackend
from lake_io.raw_reader import open_raw_container


_REOPEN = """
import json
import os
from pathlib import Path
import sys

# Load only the pinned implementation and reopen the provided local stores.
src, initial, failed, replay = map(Path, sys.argv[1:])
sys.path.insert(0, str(src))
from generalization.cdc_offline import OfflineCDC
from generalization.synthetic_replay_cdc import capture_replay_batch
from generalization.synthetic_source_replay import build_synthetic_replay

restored = OfflineCDC.reopen_local(initial)
try:
    OfflineCDC.reopen_local(failed)
except OSError as exc:
    refusal = str(exc)
else:
    raise AssertionError('unconfirmed initial snapshot reopened')

# A verified snapshot alone is eligible for its first replay batch after reopen.
plan = build_synthetic_replay(T0_us=100, num=2, den=1)
replay_session = OfflineCDC.reopen_local(replay)
assert (replay_session.checkpoint, replay_session.applied_count, replay_session.rows('fixture_state')) == (0, 0, [])
confirmed, token = capture_replay_batch(replay_session, plan, limit=1)
print(json.dumps(dict(pid=os.getpid(), position=restored.checkpoint,
                      applied=restored.applied_count, rows=restored.rows('orders'),
                      refusal=refusal, replay_position=confirmed.position,
                      replay_seq=token['seq'])))
"""


def test_initial_snapshot_reopens_in_child_before_any_changes(tmp_path, monkeypatch):
    initial, failed, replay = (tmp_path / name for name in ('initial', 'failed', 'replay'))
    rows = [{'key': 'o1', 'status': 'new', 'amount': 10, 'data_origin': 'synthetic'}]
    cdc_offline.OfflineCDC.start_local(initial, snapshot={'orders': rows}, checkpoint=10)
    cdc_offline.OfflineCDC.start_local(replay, snapshot={'fixture_state': []}, checkpoint=0)
    assert (initial / 'checkpoint.json').is_file()

    # The failed initial candidate reaches verified raw storage, but no pointer selects it.
    attempts = []

    def refuse_initial_pointer(source, target):
        assert target == failed / 'checkpoint.json'
        record = json.loads(source.read_bytes())
        backend = LocalBackend(failed, policy=DatasetPolicy('fault_test', batch_id='c' * 64))
        with open_raw_container(backend, record['name'], record['version']) as raw:
            assert json.load(raw) == {'snapshot': {'orders': rows}, 'initial_position': 10, 'batches': []}
        attempts.append(record['position'])
        raise OSError('synthetic initial pointer failure')

    with monkeypatch.context() as fault:
        fault.setattr(cdc_offline.os, 'replace', refuse_initial_pointer)
        with pytest.raises(OSError, match='^cdc_local_checkpoint_storage_failed$') as initial_error:
            cdc_offline.OfflineCDC.start_local(failed, snapshot={'orders': rows}, checkpoint=10)
        # An initial snapshot failure has no previous confirmed position to report.
        assert type(initial_error.value) is OSError
    assert attempts == [10] and not (failed / 'checkpoint.json').exists()

    src = Path(__file__).resolve().parents[1] / 'src'
    proc = subprocess.run(
        [sys.executable, '-I', '-B', '-c', _REOPEN, str(src), str(initial), str(failed), str(replay)],
        stdin=subprocess.DEVNULL, text=True, capture_output=True, cwd=tmp_path,
        env={'LANG': 'C.UTF-8'}, timeout=15,
    )
    assert proc.returncode == 0, proc.stderr
    result = json.loads(proc.stdout)
    assert result.pop('pid') != os.getpid()
    assert result == dict(position=10, applied=0, rows=rows,
                          refusal='cdc_local_checkpoint_restore_failed', replay_position=1, replay_seq=1)
    recovered_replay = cdc_offline.OfflineCDC.reopen_local(replay)
    assert (recovered_replay.checkpoint, recovered_replay.applied_count) == (1, 1)

    # A confirmed empty batch is history, unlike an initial snapshot with no batches.
    empty_batch_root = tmp_path / 'unbound-empty-batch'
    unbound = cdc_offline.OfflineCDC.start_local(empty_batch_root, snapshot={'fixture_state': []}, checkpoint=0)
    unbound.capture_local([])
    pointer = empty_batch_root / 'checkpoint.json'
    original_pointer = pointer.read_bytes()
    unbound = cdc_offline.OfflineCDC.reopen_local(empty_batch_root)
    assert (unbound.checkpoint, unbound.applied_count) == (0, 0)
    with pytest.raises(ValueError, match='^replay_cdc_plan_unbound$'):
        capture_replay_batch(unbound, build_synthetic_replay(T0_us=100, num=2, den=1), limit=1)
    assert pointer.read_bytes() == original_pointer
