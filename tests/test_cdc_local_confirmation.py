"""Exercise the public local confirmation boundary with real synthetic files."""
from contextlib import contextmanager
import hashlib
import json

import pytest

from generalization import cdc_offline
from lake_io import DatasetPolicy, LocalBackend
from lake_io.raw_reader import RawIntegrityError, open_raw_container
from test_cdc_offline import capture, full_cdc, setup


def test_cdc_local_confirmation_preserves_rows_and_position_on_io_failure(tmp_path, capture, monkeypatch):
    storage, consumer = setup(capture)
    changes = capture['changes']
    root = tmp_path / 'confirmed'
    receipt = consumer.capture_local(changes[:2], root=root)
    assert (consumer.checkpoint, storage.applied_count, storage.rows('orders')) == (
        30, 2, full_cdc(capture, 30),
    )
    assert receipt.position == 30

    def read_confirmed():
        # Verify independently that the receipt pins the complete input rows and both positions.
        backend = LocalBackend(root, policy=DatasetPolicy("fault_test", batch_id="c" * 64))
        with open_raw_container(backend, receipt.name, receipt.version) as raw:
            payload = raw.read()
        assert hashlib.sha256(payload).hexdigest() == receipt.version
        assert json.loads(payload) == {'from_position': 10, 'through_position': 30,
                                       'changes': changes[:2]}
        return payload

    confirmed = read_confirmed()
    first_batch = json.loads(confirmed)
    assert receipt.from_position == first_batch['from_position'] == 10 < first_batch['changes'][0]['lsn']
    assert receipt.through_position == receipt.position == first_batch['through_position'] == 30
    real_ingest = LocalBackend.ingest_raw

    def wrong_bytes(backend, source, name, *, expected_sha256):
        wrong = tmp_path / 'wrong.json'
        wrong.write_bytes(b'{"changes":[]}')
        return real_ingest(backend, wrong, name)

    def fail_write(*args, **kwargs):
        raise OSError('synthetic write failure')

    @contextmanager
    def fail_at_read_exit(backend, name, version):
        # The real file is opened and consumed, but the final check refuses it.
        with open_raw_container(backend, name, version) as raw:
            yield raw
        raise RawIntegrityError('synthetic exit verification failure')

    for case, target, method, fault, reason in (
        ('write', LocalBackend, 'ingest_raw', fail_write, 'cdc_local_storage_failed'),
        ('wrong-version', LocalBackend, 'ingest_raw', wrong_bytes, 'cdc_local_confirmation_failed'),
        ('late-read', cdc_offline, 'open_raw_container', fail_at_read_exit, 'cdc_local_confirmation_failed'),
    ):
        with monkeypatch.context() as faults:
            faults.setattr(target, method, fault)
            with pytest.raises(OSError, match=f'^{reason}$'):
                consumer.capture_local(changes[1:], root=tmp_path / case)
        assert (consumer.checkpoint, storage.applied_count, storage.rows('orders')) == (
            30, 2, full_cdc(capture, 30),
        )
        assert read_confirmed() == confirmed

    # A new explicit caller invocation (not an automatic retry) can advance.
    next_root = tmp_path / 'next-confirmed'
    second = consumer.capture_local(changes[1:], root=next_root)
    # A verified batch reports inputs, net new history entries, and repeat identities separately.
    backend = LocalBackend(next_root, policy=DatasetPolicy('fault_test', batch_id='c' * 64))
    with open_raw_container(backend, second.name, second.version) as raw:
        last_batch = json.load(raw)
    # The mixed retry's reported endpoints are exactly the stored batch endpoints.
    assert second.from_position == last_batch['from_position'] == 30
    assert second.through_position == second.position == last_batch['through_position'] == 60
    assert (second.received_changes, second.applied_changes, second.replay_duplicates) == (4, 3, 1)
    assert (consumer.checkpoint, storage.applied_count, storage.rows('orders')) == (
        60, 5, full_cdc(capture, 60),
    )
