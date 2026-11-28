"""Verify P2 synthetic file confirmation using the real lake backend, without a DB."""
import json

import pytest

from _locks import HeldLock
from lake_io import DatasetPolicy, LocalBackend
from lake_io.policy import fault_dataset
from test_cdc_offline import capture, setup  # Reuse #162 fixture and snapshot builder.


# Only the existing fault-test namespace in a fresh pytest scratch root may be written.
_BATCH = "c" * 64
_DATASET = fault_dataset(_BATCH, "tmp")


def _publish(backend, partition, version, payload, *, fail=False):
    def before_pointer_replace():
        raise OSError("synthetic interruption before publication")

    with HeldLock(_DATASET, partition) as lock:
        stage = backend.staging_dir(_DATASET, partition, version, exclusive=True)
        # Only the lake-owned staging path is written; readers never scan it directly.
        (stage / "capture.json").write_text(json.dumps(payload), encoding="utf-8")
        backend.publish(_DATASET, partition, version, lock=lock,
                        _hooks={"before_pointer_replace": before_pointer_replace} if fail else None)
    with backend.reading(f"confirm-{version}", _DATASET, partition, verify=True) as (manifest, files):
        assert manifest.version == version and len(files) == 1
        assert json.loads(files[0].read_bytes()) == payload


def _restore(backend, fixture):
    # Rebuild both objects from the pinned snapshot and a verified file, not from a retained sink.
    storage, consumer = setup(fixture)
    with backend.reading("resume-checkpoint", _DATASET, "checkpoint", verify=True) as (_, files):
        assert len(files) == 1
        checkpoint = json.loads(files[0].read_bytes())
    with backend.reading("resume-changes", _DATASET, "changes", verify=True) as (manifest, files):
        assert len(files) == 1
        changes = json.loads(files[0].read_bytes())
        receipt = storage.persist(consumer.stage(changes))
        if checkpoint["changes_version"] == manifest.version:
            # Bind the saved checkpoint to both the verified version and its fixed source position.
            assert checkpoint["position"] == max(change["lsn"] for change in changes)
            consumer.advance(receipt)
        else:
            assert checkpoint == {"position": consumer.checkpoint, "changes_version": None}
    return storage, consumer


def test_cdc_change_file_and_checkpoint_restore_across_interruption(tmp_path, capture):
    root = tmp_path / "synthetic-cdc-lake"
    assert not root.exists()
    policy = DatasetPolicy("fault_test", batch_id=_BATCH)
    backend = LocalBackend(root, policy=policy)
    storage, consumer = setup(capture)
    first, through = capture["steps"][0]["expected_checkpoint"], capture["steps"][0]["through"]
    changes = [change for change in capture["changes"] if first < change["lsn"] <= through]
    _publish(backend, "checkpoint", "initial", {"position": first, "changes_version": None})
    batch = consumer.stage(changes)

    # Inject failure after file sync but before the manifest pointer changes. No confirmation is issued.
    with pytest.raises(OSError, match="synthetic interruption"):
        _publish(backend, "changes", "interrupted", changes, fail=True)
    assert backend.manifest(_DATASET, "changes") is None
    assert (consumer.checkpoint, storage.applied_count) == (first, 0)
    with backend.reading("unchanged", _DATASET, "checkpoint", verify=True) as (manifest, _):
        assert manifest.version == "initial"

    # Model an explicit new attempt on the saved fixture; never adopt the failed version.
    _publish(backend, "changes", "confirmed", changes)
    storage.persist(batch)
    del storage, consumer, backend, batch  # Interrupt after verified file storage, before advancement.

    backend = LocalBackend(root, policy=policy)
    restored, resumed = _restore(backend, capture)
    assert resumed.checkpoint == first
    retry_batch = resumed.stage(changes)
    assert retry_batch.replay_duplicates == capture["steps"][2]["expected_replay_duplicates"]
    receipt = restored.persist(retry_batch)
    assert resumed.checkpoint == first
    _publish(backend, "checkpoint", "advanced", {"position": through, "changes_version": "confirmed"})
    resumed.advance(receipt)
    del restored, resumed, backend, receipt, retry_batch

    # The next reader uses only the verified lake files and fixed snapshot again.
    restored, resumed = _restore(LocalBackend(root, policy=policy), capture)
    assert resumed.checkpoint == capture["steps"][2]["expected_checkpoint"]
    assert restored.rows("orders") == capture["steps"][2]["expected_rows"]
    assert restored.applied_count == len(changes)
