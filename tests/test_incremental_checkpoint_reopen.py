"""Verify restore and failure preservation using a private synthetic raw store."""
import json
from pathlib import Path

import pytest

from generalization import incremental_raw_confirmation as confirmation
from generalization.incremental_overlap import EventRow
from lake_io import LocalBackend
from lake_io.raw_reader import open_raw_container


def test_atomic_checkpoint_reopens_only_against_verified_raw(tmp_path, monkeypatch):
    root = tmp_path / 'fixture'
    checkpoints = root / 'checkpoint.json'
    capture = confirmation.SyntheticIncrementalCapture(root, watermark_us=100)
    _, version = capture.confirm((EventRow('first', 150),), cut_us=200, overlap_minutes=1)
    previous = checkpoints.read_bytes()
    assert json.loads(previous) == {'position': 200, 'version': version}
    del capture

    # A fresh object must reconstruct both the position and previous rows from files.
    capture = confirmation.SyntheticIncrementalCapture.reopen(root)
    assert capture.watermark_us == 200
    real_ingest = LocalBackend.ingest_raw

    def fail_ingest(*args, **kwargs):
        raise OSError('injected write failure')

    def accept_without_storage(*args, **kwargs):
        return Path('unverified')

    def fail_replace(*args, **kwargs):
        raise OSError('injected atomic replace failure')

    for target, name, fault, reason in (
        (LocalBackend, 'ingest_raw', fail_ingest, 'incremental_raw_storage_failed'),
        (LocalBackend, 'ingest_raw', accept_without_storage, 'incremental_raw_readback_failed'),
        (confirmation.os, 'replace', fail_replace, 'incremental_checkpoint_storage_failed'),
    ):
        with monkeypatch.context() as faults:
            faults.setattr(target, name, fault)
            with pytest.raises(OSError, match=f'^{reason}$'):
                capture.confirm((EventRow('not-confirmed', 250),), cut_us=300, overlap_minutes=1)
        assert checkpoints.read_bytes() == previous and capture.watermark_us == 200
        assert confirmation.SyntheticIncrementalCapture.reopen(root).watermark_us == 200
    assert LocalBackend.ingest_raw is real_ingest

    # A different explicit batch succeeds and carries the first batch's restored row.
    name, next_version = capture.confirm((EventRow('next', 350),), cut_us=400, overlap_minutes=1)
    assert next_version != version
    with open_raw_container(capture.backend, name, next_version) as raw:
        assert [row['key'] for row in json.load(raw)['rows']] == ['first', 'next']
    assert confirmation.SyntheticIncrementalCapture.reopen(root).watermark_us == 400

    # A valid content version cannot validate a mismatched position, and a
    # plausible position alone cannot compensate for a missing raw version.
    for record in ({'position': 401, 'version': next_version}, {'position': 400, 'version': 'f' * 64}):
        checkpoints.write_text(json.dumps(record))
        with pytest.raises(OSError, match='^incremental_checkpoint_restore_failed$'):
            confirmation.SyntheticIncrementalCapture.reopen(root)
