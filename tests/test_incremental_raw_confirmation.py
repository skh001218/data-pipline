"""Test an actual local raw write and reread before a synthetic checkpoint move."""
import json
from pathlib import Path

import pytest

from generalization import incremental_raw_confirmation as confirmation
from generalization.incremental_overlap import EventRow
from lake_io import LocalBackend
from lake_io.raw_reader import open_raw_container


def test_next_position_requires_verified_raw_batch(tmp_path, monkeypatch):
    rows = (EventRow('a', 100, 'first'), EventRow('b', 150, 'late'))
    good = confirmation.SyntheticIncrementalCapture(tmp_path / 'good', watermark_us=100)
    raw_name, version = good.confirm(rows, cut_us=200, overlap_minutes=1)
    assert good.watermark_us == 200
    # Read the exact version again through lake_io and compare independent row expectations.
    with open_raw_container(good.backend, raw_name, version) as raw:
        assert json.load(raw) == {
            'prior_watermark_us': 100, 'next_watermark_us': 200,
            'rows': [{'key': 'a', 'event_us': 100, 'value': 'first', 'data_origin': 'synthetic'},
                     {'key': 'b', 'event_us': 150, 'value': 'late', 'data_origin': 'synthetic'}],
        }

    # Trigger the real immutable raw store's existing-version refusal.
    blocked = confirmation.SyntheticIncrementalCapture(tmp_path / 'blocked', watermark_us=100)
    seed = tmp_path / 'seed.json'
    seed.write_bytes(b'already present')
    blocked.backend.ingest_raw(seed, raw_name)
    with pytest.raises(OSError, match='^incremental_raw_storage_failed$'):
        blocked.confirm(rows, cut_us=200, overlap_minutes=1)
    assert blocked.watermark_us == 100

    # Store incorrect bytes via the real ingest path; the real reader must reject the version.
    actual_ingest = LocalBackend.ingest_raw
    wrong = confirmation.SyntheticIncrementalCapture(tmp_path / 'wrong', watermark_us=100)
    def wrong_bytes(backend, src, name, expected_sha256=None):
        return actual_ingest(backend, seed, name)

    with monkeypatch.context() as faults:
        faults.setattr(LocalBackend, 'ingest_raw', wrong_bytes)
        with pytest.raises(OSError, match='^incremental_raw_batch_mismatch$'):
            wrong.confirm(rows, cut_us=200, overlap_minutes=1)
    assert wrong.watermark_us == 100

    # A storage success response without a file is not confirmation; the real read fails.
    lost = confirmation.SyntheticIncrementalCapture(tmp_path / 'lost', watermark_us=100)
    with monkeypatch.context() as faults:
        faults.setattr(LocalBackend, 'ingest_raw', lambda backend, *a, **kw: Path('unverified'))
        with pytest.raises(OSError, match='^incremental_raw_readback_failed$'):
            lost.confirm(rows, cut_us=200, overlap_minutes=1)
    assert lost.watermark_us == 100
