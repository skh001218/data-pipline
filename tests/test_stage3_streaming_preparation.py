"""고정 합성 bronze로 native 게시의 full-list 선적재 우회를 확인한다."""
from contextlib import contextmanager, nullcontext
from datetime import timedelta
from importlib import import_module
import json
from pathlib import Path
import sys
from types import ModuleType
from unittest.mock import Mock

import psycopg
import pyarrow.parquet as pq
import pytest

from ingest import silver, stage2_day_lake, stage2_day_run, stage3_day_run
from lake_io import ManifestError
from test_stage3_memory_consumption import (
    ALLOWED, DAY, DUPLICATE, READER, RUN, SOURCE, _replace_fixture_day, _row_multiset,
    bronze_backend, bronze_row, fixed_rows,
)


def test_native_prepare_does_not_call_full_list_reader(bronze_backend, monkeypatch):
    """기존 reader API는 남기되 새 native 준비가 그 API를 사용하면 실패한다."""
    backend = bronze_backend()
    observed = []
    def forbidden(*args, **kwargs):
        raise AssertionError('native 준비에서 전일 raw 리스트 reader 호출 금지')
    def stop_before_publication(backend, reader_id, day, bronze, prepared):
        observed.append((bronze, prepared))
        return {'status': 'hold'}
    monkeypatch.setattr(silver, 'read_bronze_day', forbidden)
    with pytest.raises(stage2_day_lake.SilverDayPublicationError) as caught:
        stage2_day_lake.publish_silver_day(
            backend, reader_id='stream-red', source_file_id=SOURCE,
            expected_run_id='synthetic-bronze', run_id='stream-synthetic', day=DAY,
            expected_input_count=1, prepared_validator=stop_before_publication,
        )
    assert caught.value.receipt['stage'] == 'quality_gate'
    assert len(observed) == 1
    bronze, prepared = observed[0]
    assert bronze.rows == [] and bronze.input_count == prepared.input_count == 1
    assert bronze.original_field_missing_counts is not None
    assert all(output['status'] == 'not_published' for output in caught.value.receipt['datasets'].values())


BATCH_SIZE = 2
BASELINE_INGEST = Path(__file__).resolve().parents[2] / "stage3-memory-fixed/repo/src/ingest"
MISSING_COUNTS = {
    "event_time": 0, "event_type": 0, "product_id": 0, "category_id": 0,
    "category_code": 1, "brand": 3, "price": 0, "user_id": 0, "user_session": 2,
}


@pytest.fixture
def baseline_silver(monkeypatch):
    """PR62 원본을 별도 패키지로 읽어 기준 reader와 분류를 사용한다."""
    name = "_stage3_streaming_pr62_ingest"
    package = ModuleType(name)
    package.__path__ = [str(BASELINE_INGEST)]
    monkeypatch.setitem(sys.modules, name, package)
    return import_module(f"{name}.silver")


@pytest.fixture
def cross_batch_rows(fixed_rows):
    """정상 및 격리 재전송을 원본과 다른 배치에 배치한다."""
    return [fixed_rows[index] for index in (0, 4, 2, 3, 1, 5)]


@pytest.fixture
def snapshot_trace(monkeypatch):
    """실제 공개 스냅샷에서 두 날짜의 pin과 배치 소비 시점을 기록한다."""
    public_snapshot = silver.reading_bronze_snapshot
    iter_batches = pq.ParquetFile.iter_batches
    enrich = silver._enrich
    trace = []
    pins = []

    def assert_pinned():
        assert len(pins) == 2 and all(pin.is_file() for pin in pins)

    @contextmanager
    def snapshot(backend, reader_id, source_file_id, **kwargs):
        with public_snapshot(backend, reader_id, source_file_id, **kwargs) as protected:
            assert kwargs.get("verify", True) is True
            readers = backend.data / "_manifests" / "_readers" / reader_id / "bronze_real"
            pins.extend(readers.glob(f"event_date=*/{RUN}/*"))
            assert {pin.parents[1].name for pin in pins} == {
                f"event_date={DAY}", f"event_date={DAY + timedelta(days=1)}",
            }
            assert_pinned()
            trace.append(("open",))
            try:
                yield protected
            except Exception as error:
                trace.append(("error", type(error)))
                raise
            finally:
                assert_pinned()
                trace.append(("close",))
        assert all(not pin.exists() for pin in pins)

    def batches(parquet, *args, **kwargs):
        assert_pinned()
        assert kwargs["batch_size"] == BATCH_SIZE
        for batch in iter_batches(parquet, *args, **kwargs):
            assert_pinned()
            trace.append(("batch", batch.num_rows))
            yield batch
        assert_pinned()
        trace.append(("exhausted",))

    def transform(row, day, allowed):
        assert_pinned()
        trace.append(("transform", row["source_record_no"]))
        return enrich(row, day, allowed)

    @contextmanager
    def observe():
        with monkeypatch.context() as patch:
            patch.setattr(silver, "reading_bronze_snapshot", snapshot)
            patch.setattr(pq.ParquetFile, "iter_batches", batches)
            patch.setattr(silver, "_enrich", transform)
            yield trace, pins

    return observe


def test_cross_batch_preparation_matches_pr62(
    bronze_backend, cross_batch_rows, baseline_silver, snapshot_trace,
):
    backend = bronze_backend()
    _replace_fixture_day(backend, cross_batch_rows)
    identity = dict(reader_id=READER, source_file_id=SOURCE, expected_run_id=RUN, day=DAY)
    original = baseline_silver.read_bronze_day(backend, **identity)
    expected = baseline_silver.prepare_silver_rows(original.rows, day=DAY, allowed_event_types=ALLOWED)

    with snapshot_trace() as (trace, pins):
        prepared = silver.prepare_silver_day_from_lake(
            backend, **identity, allowed_event_types=ALLOWED,
            expected_input_count=len(cross_batch_rows), batch_size=BATCH_SIZE,
        )

    bronze, actual = prepared["bronze"], prepared["silver"]
    assert (bronze.run_id, bronze.version, bronze.source_file_id, bronze.day) == (
        original.run_id, original.version, original.source_file_id, original.day,
    )
    assert bronze.rows == []
    assert bronze.original_field_missing_counts == MISSING_COUNTS
    assert (bronze.input_count, actual.input_count, actual.silver_count,
            actual.quarantine_count, actual.retransmission_count) == (6, 6, 3, 1, 2)
    assert actual.quarantine_reason_counts == expected.quarantine_reason_counts == {
        "missing_required_value": 1,
    }
    for attribute in ("silver_rows", "quarantine_rows"):
        actual_rows, expected_rows = getattr(actual, attribute), getattr(expected, attribute)
        assert _row_multiset(actual_rows) == _row_multiset(expected_rows)
        assert actual_rows == expected_rows
    assert [row["quality_flags"] for row in actual.silver_rows] == [
        [DUPLICATE], [DUPLICATE], ["price_nonpositive"],
    ]
    report = stage3_day_run._numeric_quality_report(backend, READER, DAY, bronze, actual)
    assert report["field_missing"] == {
        field: {"count": count, "denominator": 6} for field, count in MISSING_COUNTS.items()
    }

    # Python 배치 제너레이터가 다음 배치를 요청하기 전에 첫 배치가 분류된다.
    assert trace == [
        ("open",), ("batch", 2), ("transform", 1), ("transform", 4),
        ("batch", 2), ("transform", 2), ("transform", 3),
        ("batch", 2), ("exhausted",), ("close",),
    ]
    assert all(not pin.exists() for pin in pins)


def _inflate_manifest_count(backend):
    """해시가 유효한 합성 manifest만 한 행 크게 기록한다."""
    path = backend.data / "_manifests" / "_bronze_runs" / f"{RUN}.json"
    manifest = json.loads(path.read_text())
    selected = next(item for item in manifest["outputs"] if item["partition"] == f"event_date={DAY}")
    selected["rows"] += 1
    manifest["bronze_rows"] += 1
    manifest["checks"]["source_records"] += 1
    path.write_text(json.dumps(manifest))


@pytest.mark.parametrize(("damage", "stage"), [
    ("source", "read_bronze"),
    ("date", "read_bronze"),
    ("origin", "read_bronze"),
    ("manifest-count", "read_bronze"),
    ("expected-count", "input_count"),
    ("id-collision", "prepare_silver"),
    ("other-day-sha", "read_bronze"),
])
def test_invalid_snapshot_never_reaches_candidate_pointer_or_dw(
    bronze_backend, cross_batch_rows, baseline_silver, snapshot_trace, monkeypatch, tmp_path,
    damage, stage,
):
    fixture = bronze_backend("other-day-sha" if damage == "other-day-sha" else None)
    changes = {
        "source": {"source_file_id": "b" * 64},
        "date": {"event_date": DAY + timedelta(days=1)},
        "origin": {"data_origin": "replay"},
        "id-collision": {"price": "999"},
    }
    rows = [*cross_batch_rows[:-1], bronze_row(4, user_session=" ", **changes.get(damage, {}))]
    _replace_fixture_day(fixture, rows)
    if damage == "manifest-count":
        _inflate_manifest_count(fixture)
    if damage == "id-collision":
        with pytest.raises(ValueError, match="source_event_id"):
            baseline_silver.prepare_silver_rows(rows, day=DAY, allowed_event_types=ALLOWED)

    # native publisher는 실제로 호출하고 배치 크기와 외부 PG 경계만 제어한다.
    prepare = silver.prepare_silver_day_from_lake

    def prepare_with_small_batches(*args, **kwargs):
        return prepare(*args, **{**kwargs, "batch_size": BATCH_SIZE})

    def forbidden_write(*args, **kwargs):
        pytest.fail("잘못된 bronze로 쓰기 경계에 진입했다")

    def forbid(owner, name):
        boundary = Mock(side_effect=forbidden_write)
        monkeypatch.setattr(owner, name, boundary)
        return boundary

    monkeypatch.setattr(silver, "prepare_silver_day_from_lake", prepare_with_small_batches)
    monkeypatch.setattr(stage2_day_run, "SOURCE_FILE_ID", SOURCE)
    monkeypatch.setattr(stage2_day_run, "BRONZE_RUN", RUN)
    monkeypatch.setattr(stage2_day_run, "EXPECTED_INPUT_COUNT", len(rows) + int(damage == "expected-count"))
    connect = Mock(return_value=nullcontext(object()))
    monkeypatch.setattr(psycopg, "connect", connect)
    pg = Mock(spec=["settings", "preflight", "prepare", "publish", "cleanup", "verify_absence"])
    pg.settings = {}
    pg.prepare.side_effect = pg.publish.side_effect = forbidden_write
    writer = forbid(silver, "write_silver_candidates")
    staging = forbid(stage2_day_lake.SilverDayBackend, "staging_dir")
    pointer = forbid(stage2_day_lake.SilverDayBackend, "publish")
    locks = forbid(stage2_day_lake, "PartitionLock")

    run_id = "synthetic-silver"
    receipt = stage2_day_run._new_receipt(run_id)
    with snapshot_trace() as (trace, pins):
        stage2_day_run._execute(pg, fixture.root, run_id, tmp_path, receipt)

    publication = receipt["silver"]["receipt"]
    assert publication["stage"] == stage
    assert receipt["status"] == "unpublished" and receipt["silver"]["status"] == "failed"
    assert all(item["status"] == "not_published" for item in publication["datasets"].values())
    connect.assert_called_once()
    pg.preflight.assert_called_once()
    for boundary in (writer, staging, pointer, locks, pg.prepare, pg.publish, pg.cleanup):
        boundary.assert_not_called()
    for dataset in publication["datasets"]:
        assert fixture.manifest(dataset, f"event_date={DAY}") is None

    assert all(not pin.exists() for pin in pins)
    if damage == "other-day-sha":
        assert trace == []
        reader_root = fixture.data / "_manifests" / "_readers" / run_id
        assert not any(path.is_file() for path in reader_root.rglob("*"))
    else:
        assert [event for event in trace if event[0] == "batch"] == [("batch", 2)] * 3
        assert ("transform", 3) in trace
        assert trace[-1] == ("close",)
    if damage == "manifest-count":
        assert trace[-3:] == [("exhausted",), ("error", ManifestError), ("close",)]
