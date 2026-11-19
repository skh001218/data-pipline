"""불변 메타데이터와 정확한 버전 읽기의 파일 저장소 회귀 시험."""
import json

import pytest

from lake_io import DatasetPolicy, LocalBackend, LockRequiredError, ManifestError
from lake_io import bronze_runs as bronze
from test_candidate_protection import DAY1, DAY2, SOURCE, backend, local_lock_doubles, publish, stage


def metadata(backend, kind, key):
    return backend.data / "_manifests" / f"_bronze_{kind}" / f"{key}.json"


def test_reprocess_drops_dates_and_empty_run_hides_old_outputs(backend, local_lock_doubles):
    old = publish(backend, "old", stage(backend, "old")).run
    original = metadata(backend, "runs", "old").read_bytes()
    assert publish(backend, "less", stage(backend, "less", (DAY1,))).run.bronze_rows == 1
    with bronze.reading_bronze_snapshot(backend, "reader", SOURCE) as snapshot:
        assert [out.partition for out in snapshot.run.outputs] == [DAY1[1]]
        assert snapshot.files[0][0].parent.name == "v=less"
    assert backend.manifest(*DAY2).version == "old"
    assert publish(backend, "empty", {}).run.outputs == ()
    with bronze.reading_bronze_snapshot(backend, "reader", SOURCE) as snapshot:
        assert snapshot.run.run_id == "empty"
        assert snapshot.files == ()
    assert bronze.read_bronze_run(backend, "old") == old
    assert metadata(backend, "runs", "old").read_bytes() == original
    with pytest.raises(ManifestError, match="이미 사용"):
        publish(backend, "old", {})


def test_normal_bronze_entry_points_cannot_bypass_snapshot(backend, local_lock_doubles):
    outputs = stage(backend, "run", (DAY1,))
    with pytest.raises(ManifestError, match="활성"):
        with bronze.reading_bronze_snapshot(backend, "reader", SOURCE):
            pass
    with pytest.raises(LockRequiredError, match="publish_bronze_run"):
        backend.publish(*DAY1, "run", lock=None)
    publish(backend, "run", outputs)
    with pytest.raises(ManifestError, match="reading_bronze_snapshot"):
        backend.pin_read("reader", *DAY1)
    maintenance = LocalBackend(backend.root, policy=DatasetPolicy("maintenance"))
    before = metadata(backend, "active", SOURCE).read_bytes()
    with pytest.raises(ValueError, match="real"):
        publish(maintenance, "maintenance", {})
    assert metadata(backend, "active", SOURCE).read_bytes() == before
    assert bronze.read_bronze_run(backend, "maintenance") is None


def test_reader_retries_after_active_pointer_changes_during_pin(backend, local_lock_doubles, monkeypatch):
    publish(backend, "old", stage(backend, "old", (DAY1,)))
    replacement = stage(backend, "new", (DAY1,))
    pin_version = backend.pin_version
    pins = []

    def pin(reader, manifest):
        token = pin_version(reader, manifest)
        pins.append((manifest, token))
        if manifest.version == "old":
            publish(backend, "new", replacement)
        return token

    monkeypatch.setattr(backend, "pin_version", pin)
    with bronze.reading_bronze_snapshot(backend, "reader", SOURCE) as snap:
        assert snap.run.run_id == "new"
        assert snap.files[0][0].parent.name == "v=new"
        assert len(pins) == 2
        assert backend._pinned_versions(*DAY1) == {"new"}
    assert backend._pinned_versions(*DAY1) == set()


@pytest.mark.parametrize("damage", [
    "duplicate-key", "duplicate-file", "duplicate-output", "path-alias", "path-parent",
    "path-prefix", "wrong-run", "wrong-version", "wrong-source", "wrong-total",
    "boolean-total", "bad-checks", "not-object",
])
def test_damaged_active_metadata_fails_closed(backend, local_lock_doubles, damage):
    publish(backend, "old", stage(backend, "old", (DAY1,)))
    publish(backend, "run", stage(backend, "run", (DAY1,)))
    path = metadata(backend, "runs", "run")
    value = json.loads(path.read_text())
    entry = value["outputs"][0]
    file = entry["files"][0]
    if damage == "duplicate-key":
        path.write_text('{"run_id":"other",' + path.read_text()[1:])
    else:
        match damage:
            case "duplicate-file":
                entry["files"].append(file)
            case "duplicate-output":
                value["outputs"].append(entry)
            case "path-alias":
                file["path"] = "./data.parquet"
            case "path-parent":
                file["path"] = "../data.parquet"
            case "path-prefix":
                entry["files"].append({**file, "path": file["path"] + "/child"})
            case "wrong-run":
                value["run_id"] = "other"
            case "wrong-version":
                entry["version"] = "other"
            case "wrong-source":
                value["source_file_id"] = "b" * 64
            case "wrong-total":
                value["bronze_rows"] = 2
            case "boolean-total":
                value["bronze_rows"] = True
            case "bad-checks":
                value["checks"]["source_records"] = True
            case "not-object":
                value = []
        path.write_text(json.dumps(value))
    with pytest.raises(ManifestError):
        bronze.active_bronze_run(backend, SOURCE)
    maintenance = LocalBackend(backend.root, policy=DatasetPolicy("maintenance"))
    with bronze.PartitionLock.connect("unused", *DAY1) as lock:
        with pytest.raises(ManifestError):
            maintenance.cleanup(*DAY1, lock=lock, retention_s=-1)
    assert maintenance.list_versions(*DAY1) == ["old", "run"]
    assert not maintenance._tombstone(*DAY1, "old").parent.exists()
