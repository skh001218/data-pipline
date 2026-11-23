"""합성 게시본을 사용해 보호된 읽기와 입력 fingerprint의 연결을 검증한다."""

from contextlib import contextmanager
import hashlib
import json

import pytest

from _locks import HeldLock
from ingest import fault_identity
from lake_io import DatasetPolicy, LocalBackend, ManifestError, bronze_runs
from test_candidate_protection import DAY1, DAY2, SOURCE, local_lock_doubles, publish, stage


DATASET = "silver_events"
FIRST_PARTITION = "event_date=2019-10-01"
SECOND_PARTITION = "event_date=2019-10-02"
READER_ID = "fingerprint-test"
BRONZE_RUN_ID = "bridge-bronze-v1"
QUARANTINE = ("quarantine_bronze_split", f"source_file_id={SOURCE}")
BRONZE_OUTPUTS = (DAY1, DAY2, QUARANTINE)


def _publish(backend, partition, version):
    staging = backend.staging_dir(DATASET, partition, version)
    for name in ("z.txt", "a.txt"):
        (staging / name).write_text(f"{partition}/{version}/{name}", encoding="utf-8")
    with HeldLock(DATASET, partition) as lock:
        return backend.publish(DATASET, partition, version, lock=lock)


@pytest.fixture
def backend(tmp_path):
    return LocalBackend(tmp_path / "lake", policy=DatasetPolicy("real"))


@pytest.fixture
def released_versions(backend, monkeypatch):
    released = []
    unpin = backend.unpin

    def observe_unpin(reader_id, manifest, token):
        unpin(reader_id, manifest, token)
        if reader_id == READER_ID:
            released.append((manifest.partition, manifest.version))

    monkeypatch.setattr(backend, "unpin", observe_unpin)
    return released


def test_fingerprint_matches_verified_public_manifests(backend, monkeypatch, released_versions):
    manifests = [
        _publish(backend, SECOND_PARTITION, "second-v2"),
        _publish(backend, FIRST_PARTITION, "first-v1"),
    ]
    sources = [
        (DATASET, SECOND_PARTITION, "second-v2"),
        (DATASET, FIRST_PARTITION, "first-v1"),
    ]
    # manifest의 다섯 열로 제품 해시 함수와 독립적인 기대값을 계산한다.
    rows = [
        [manifest.dataset, manifest.partition, manifest.version, file["path"], file["sha256"]]
        for manifest in manifests
        for file in manifest.files
    ]
    encoded = json.dumps(sorted(rows), ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    expected = hashlib.sha256(encoded).hexdigest()

    reading = backend.reading
    fingerprint = fault_identity.input_fingerprint
    active = set()

    @contextmanager
    def observe_reading(reader_id, dataset, partition, *, verify):
        assert reader_id == READER_ID
        assert verify is True
        with reading(reader_id, dataset, partition, verify=verify) as result:
            active.add(partition)
            try:
                yield result
            finally:
                active.remove(partition)

    def fingerprint_while_pinned(rows):
        assert active == {FIRST_PARTITION, SECOND_PARTITION}
        assert released_versions == []
        return fingerprint(rows)

    # 실제 reader에 위임하고 해시 계산 시점의 pin 수명을 관찰한다.
    monkeypatch.setattr(backend, "reading", observe_reading)
    monkeypatch.setattr(fault_identity, "input_fingerprint", fingerprint_while_pinned)
    assert fault_identity.input_fingerprint_from_lake(
        backend, reader_id=READER_ID, sources=sources
    ) == expected

    assert not active
    assert sorted(released_versions) == [
        (FIRST_PARTITION, "first-v1"),
        (SECOND_PARTITION, "second-v2"),
    ]


def test_corrupt_file_rejects_input_and_releases_both_readers(backend, released_versions):
    _publish(backend, FIRST_PARTITION, "first-v1")
    _publish(backend, SECOND_PARTITION, "second-v2")
    with backend.reading("fixture-reader", DATASET, SECOND_PARTITION, verify=True) as (_, files):
        damaged = files[0]
        # 크기를 유지해 파일 해시 검증이 실행되는지 확인한다.
        damaged.write_bytes(b"x" * damaged.stat().st_size)

    with pytest.raises(ManifestError, match="해시 불일치"):
        fault_identity.input_fingerprint_from_lake(
            backend,
            reader_id=READER_ID,
            sources=[
                (DATASET, FIRST_PARTITION, "first-v1"),
                (DATASET, SECOND_PARTITION, "second-v2"),
            ],
        )
    assert sorted(released_versions) == [
        (FIRST_PARTITION, "first-v1"),
        (SECOND_PARTITION, "second-v2"),
    ]


def test_noncurrent_expected_version_is_rejected_and_reader_released(backend, released_versions):
    _publish(backend, FIRST_PARTITION, "old-v1")
    _publish(backend, FIRST_PARTITION, "current-v2")

    # 이전 버전이 남아 있어도 요청과 현재 보호 manifest가 다르면 거부한다.
    with pytest.raises((ValueError, ManifestError)):
        fault_identity.input_fingerprint_from_lake(
            backend, reader_id=READER_ID, sources=[(DATASET, FIRST_PARTITION, "old-v1")]
        )
    assert released_versions == [(FIRST_PARTITION, "current-v2")]


@pytest.fixture
def bronze_run(backend, local_lock_doubles):
    return publish(backend, BRONZE_RUN_ID, stage(backend, BRONZE_RUN_ID, BRONZE_OUTPUTS)).run


@pytest.mark.parametrize("include_quarantine", [False, True], ids=["bronze", "bronze-and-quarantine"])
def test_bronze_fingerprint_matches_selected_public_snapshot_output(
    backend, bronze_run, monkeypatch, released_versions, include_quarantine
):
    silver = _publish(backend, FIRST_PARTITION, "silver-v1")
    selected = [DAY1, QUARANTINE] if include_quarantine else [DAY1]
    with bronze_runs.reading_bronze_snapshot(backend, "fixture-reader", SOURCE, verify=True) as snapshot:
        assert snapshot.run == bronze_run
        assert len(snapshot.files) == 3
        rows = [
            [output.dataset, output.partition, output.version, file.path, file.sha256]
            for output in snapshot.run.outputs
            if (output.dataset, output.partition) in selected
            for file in output.files
        ]
    rows.extend(
        [silver.dataset, silver.partition, silver.version, file["path"], file["sha256"]]
        for file in silver.files
    )
    encoded = json.dumps(sorted(rows), ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    expected = hashlib.sha256(encoded).hexdigest()
    sources = [
        (DATASET, FIRST_PARTITION, "silver-v1"),
        *((dataset, partition, BRONZE_RUN_ID) for dataset, partition in selected),
    ]

    read_snapshot = bronze_runs.reading_bronze_snapshot
    reading = backend.reading
    fingerprint = fault_identity.input_fingerprint
    snapshot_calls = []
    silver_readers = []

    def observe_snapshot(target_backend, reader_id, source, *, verify):
        assert target_backend is backend
        snapshot_calls.append((reader_id, source, verify))
        return read_snapshot(target_backend, reader_id, source, verify=verify)

    @contextmanager
    def observe_reading(reader_id, dataset, partition, *, verify):
        assert (reader_id, dataset, partition, verify) == (READER_ID, DATASET, FIRST_PARTITION, True)
        with reading(reader_id, dataset, partition, verify=verify) as result:
            silver_readers.append(result[0].version)
            try:
                yield result
            finally:
                silver_readers.pop()

    def fingerprint_while_pinned(rows):
        # 스냅샷은 해시에 선택되지 않은 출력을 포함한 전체 run을 보호한다.
        assert snapshot_calls == [(READER_ID, SOURCE, True)]
        assert silver_readers == ["silver-v1"]
        assert released_versions == []
        return fingerprint(rows)

    monkeypatch.setattr(bronze_runs, "reading_bronze_snapshot", observe_snapshot)
    monkeypatch.setattr(backend, "reading", observe_reading)
    monkeypatch.setattr(fault_identity, "input_fingerprint", fingerprint_while_pinned)
    assert fault_identity.input_fingerprint_from_lake(
        backend,
        reader_id=READER_ID,
        sources=sources,
        bronze_source_file_id=SOURCE,
        bronze_expected_run_id=BRONZE_RUN_ID,
    ) == expected
    assert snapshot_calls == [(READER_ID, SOURCE, True)]
    assert silver_readers == []
    assert sorted(released_versions) == sorted([
        (FIRST_PARTITION, "silver-v1"),
        *((partition, BRONZE_RUN_ID) for _, partition in BRONZE_OUTPUTS),
    ])


@pytest.mark.parametrize(
    ("expected_run", "expected_version"),
    [(BRONZE_RUN_ID, "other-version"), ("other-run", BRONZE_RUN_ID)],
    ids=["version-mismatch", "run-mismatch"],
)
def test_bronze_expectation_mismatch_releases_snapshot(
    backend, bronze_run, released_versions, expected_run, expected_version
):
    with pytest.raises((ValueError, ManifestError)):
        fault_identity.input_fingerprint_from_lake(
            backend,
            reader_id=READER_ID,
            sources=[(*DAY1, expected_version)],
            bronze_source_file_id=SOURCE,
            bronze_expected_run_id=expected_run,
        )
    assert sorted(released_versions) == sorted(
        (partition, BRONZE_RUN_ID) for _, partition in BRONZE_OUTPUTS
    )


@pytest.mark.parametrize(
    ("source", "run_id"),
    [(None, BRONZE_RUN_ID), (SOURCE, None)],
    ids=["missing-source", "missing-run"],
)
def test_bronze_requires_both_explicit_inputs(backend, bronze_run, source, run_id):
    with pytest.raises((ValueError, ManifestError)):
        fault_identity.input_fingerprint_from_lake(
            backend,
            reader_id=READER_ID,
            sources=[(*DAY1, BRONZE_RUN_ID)],
            bronze_source_file_id=source,
            bronze_expected_run_id=run_id,
        )


def test_bronze_corruption_in_unselected_output_releases_snapshot(backend, bronze_run, released_versions):
    with bronze_runs.reading_bronze_snapshot(backend, "fixture-reader", SOURCE, verify=True) as snapshot:
        quarantined = next(
            files[0]
            for output, files in zip(snapshot.run.outputs, snapshot.files, strict=True)
            if (output.dataset, output.partition) == QUARANTINE
        )
        # 선택되지 않은 격리 파일도 전체 run 검증에 포함된다.
        quarantined.write_bytes(b"x" * quarantined.stat().st_size)

    with pytest.raises(ManifestError, match="해시 불일치"):
        fault_identity.input_fingerprint_from_lake(
            backend,
            reader_id=READER_ID,
            sources=[(*DAY1, BRONZE_RUN_ID)],
            bronze_source_file_id=SOURCE,
            bronze_expected_run_id=BRONZE_RUN_ID,
        )
    assert sorted(released_versions) == sorted(
        (partition, BRONZE_RUN_ID) for _, partition in BRONZE_OUTPUTS
    )
