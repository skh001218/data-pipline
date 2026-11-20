"""합성 월 입력의 staging부터 활성 스냅샷까지 검증한다."""
from contextlib import contextmanager
import csv
from dataclasses import replace
import gzip
from hashlib import sha256
import io
import struct
from types import SimpleNamespace
from unittest.mock import Mock
import zipfile

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lake_io import (
    ActivationState, BronzePublishError, DatasetPolicy, LocalBackend, active_bronze_run, read_bronze_run,
    reading_bronze_snapshot,
)
from lake_io import run_budget
from lake_io.raw_reader import RawIntegrityError
from test_candidate_protection import local_lock_doubles  # noqa: F401


HEADER = (
    "event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session"
).split(",")
DUPLICATE = [
    "2019-10-01 00:00:00 UTC", "view", "0007", "0042", "", "한글\r\n줄",
    "0012.3400", "00010", "session",
]
OUTSIDE = ["2019-11-01 00:00:00 UTC", *DUPLICATE[1:]]
ROWS = [DUPLICATE, ["", "열 수 오류"], DUPLICATE, OUTSIDE, ["", *DUPLICATE[1:]],
        ["2019-11-31 00:00:00 UTC", *DUPLICATE[1:]]]
LIMITS = {
    "batch_rows": 2,
    "max_uncompressed_bytes": 65_536,
    "memory_limit_bytes": 64 * (1 << 20),
    "max_spill_bytes": 32 * (1 << 20),
    "max_output_bytes": 1_000_000,
    "min_free_bytes": 0,
    "spill_dir_name": "duckdb",
}
CONNINFO = "fixture-only"
CODE_VERSION = "synthetic-monthly-v15"


@pytest.fixture
def backend(tmp_path):
    # raw 수집만 하고 data는 월분할 API가 준비하도록 둔다.
    return LocalBackend(tmp_path / "lake", policy=DatasetPolicy("real"))


def csv_bytes(rows, header=HEADER):
    stream = io.StringIO(newline="")
    writer = csv.writer(stream)
    writer.writerow(header)
    writer.writerows(rows)
    return stream.getvalue().encode("utf-8")


def store(backend, tmp_path, kind, payload, *, bad_crc=False, stem="october"):
    if kind == "gzip":
        name = f"{stem}.csv.gz"
        data = bytearray(gzip.compress(payload, mtime=0))
        if bad_crc:
            data[-8] ^= 1
    else:
        name = f"{stem}.zip"
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            with archive.open("october.csv", "w", force_zip64=kind == "zip64") as member:
                member.write(payload)
        data = bytearray(buffer.getvalue())
        if kind == "zip64":
            assert struct.unpack_from("<II", data, 18) == (0xFFFFFFFF, 0xFFFFFFFF)
        if bad_crc:
            directory = data.rindex(b"PK\x01\x02")
            data[directory + 16] ^= 1

    # 손상된 압축도 저장한 컨테이너 전체의 실제 해시로 raw 검사를 통과시킨다.
    digest = sha256(data).hexdigest()
    incoming = tmp_path / name
    incoming.write_bytes(data)
    return backend.ingest_raw(incoming, name, expected_sha256=digest), digest


def run(backend, raw, digest, run_id="fixture-run", **limits):
    from ingest.pipeline import run_monthly_pipeline

    return run_monthly_pipeline(
        backend, raw.name, digest, run_id, conninfo=CONNINFO,
        **({"code_version": CODE_VERSION} | LIMITS | limits),
    )


@pytest.mark.parametrize("kind", ["zip", "gzip", "zip64"])
def test_round_trip_from_raw_after_context_exit(backend, tmp_path, local_lock_doubles, monkeypatch, kind):
    from ingest import pipeline

    raw, digest = store(backend, tmp_path, kind, csv_bytes(ROWS))
    assert not backend.data.exists()
    raw_context, list_files = pipeline.open_raw_container, pipeline.list_staging_parquets
    raw_exits = []

    @contextmanager
    def track_raw(*args):
        with raw_context(*args) as source:
            yield source
        assert source.closed
        raw_exits.append(True)

    def list_after_raw(*args, **kwargs):
        assert raw_exits == [True]
        return list_files(*args, **kwargs)

    monkeypatch.setattr(pipeline, "open_raw_container", track_raw)
    monkeypatch.setattr(pipeline, "list_staging_parquets", list_after_raw)

    result = run(backend, raw, digest)

    assert result.state is ActivationState.CONFIRMED
    assert not result.diagnostics
    namespace = backend.data / "_manifests"
    assert (namespace / "_claims" / "fixture-run.json").is_file()
    assert not (namespace / "_bronze_run_ids" / "fixture-run.json").exists()
    with reading_bronze_snapshot(backend, "fixture-reader", digest) as snapshot:
        assert snapshot.run == result.run
        assert snapshot.run.checks.source_records == len(ROWS)
        assert (snapshot.run.bronze_rows, snapshot.run.quarantine_rows) == (3, 3)
        expected_partitions = [
            ("bronze_real", "event_date=2019-10-01", 2),
            ("bronze_real", "event_date=2019-11-01", 1),
            ("quarantine_bronze_split", f"source_file_id={digest}", 3),
        ]
        assert [(item.dataset, item.partition, item.rows) for item in snapshot.run.outputs] == expected_partitions
        expected_numbers = [(1, 3), (4,), (2, 5, 6)]
        expected_file_counts = (2, 1, 2)
        for output, files, numbers, file_count in zip(
            snapshot.run.outputs, snapshot.files, expected_numbers, expected_file_counts, strict=True,
        ):
            assert output.version == "fixture-run"
            assert len(output.files) == len(files) == file_count
            rows = []
            for entry, path in zip(output.files, files, strict=True):
                assert sha256(path.read_bytes()).hexdigest() == entry.sha256
                with pq.ParquetFile(path) as parquet:
                    rows.extend(parquet.read().to_pylist())
            assert sorted(row["source_record_no"] for row in rows) == list(numbers)
            for row in rows:
                number = row["source_record_no"]
                original = ROWS[number - 1]
                assert row["source_file_id"] == digest
                assert row["source_event_id"] == sha256(f"{digest}:{number}".encode()).hexdigest()
                if output.dataset == "bronze_real":
                    assert [row[name] for name in HEADER] == original
                    assert output.partition == f"event_date={row['event_date'].isoformat()}"
                else:
                    assert row["raw_fields"] == original
                    assert row["field_count"] == len(original)
                    assert row["reason_code"] == {
                        2: "column_count_mismatch", 5: "event_time_missing", 6: "event_time_unparseable",
                    }[number]
                    assert row["detected_stage"] == "bronze_split"
                    assert row["run_id"] == "fixture-run"


def test_run_budget_checks_each_completed_batch(backend, tmp_path, local_lock_doubles, monkeypatch):
    from ingest import pipeline

    raw, digest = store(backend, tmp_path, "gzip", csv_bytes(ROWS))
    check_budget = pipeline.check_run_budget
    checks = []

    def observe(backend, run_id, **kwargs):
        stats = check_budget(backend, run_id, **kwargs)
        checks.append((set(kwargs["expected_partitions"]), stats.output_bytes))
        return stats

    monkeypatch.setattr(pipeline, "check_run_budget", observe)

    run(backend, raw, digest)

    intermediate = ("bronze_real", f"source_file_id={digest}")
    first = {intermediate, ("bronze_real", "event_date=2019-10-01"),
             ("quarantine_bronze_split", f"source_file_id={digest}")}
    all_parts = first | {("bronze_real", "event_date=2019-11-01")}
    assert [parts for parts, _ in checks] == [set(), {intermediate}, {intermediate}, {intermediate},
                                             first, all_parts, all_parts]
    assert checks[0][1] == 0
    assert all(previous[1] < current[1] for previous, current in zip(checks, checks[1:]))


@pytest.mark.parametrize("kind", ["zip", "gzip"])
def test_header_only_input_activates_empty_snapshot(backend, tmp_path, local_lock_doubles, kind):
    raw, digest = store(backend, tmp_path, kind, csv_bytes([]))

    result = run(backend, raw, digest)

    assert result.state is ActivationState.CONFIRMED
    with reading_bronze_snapshot(backend, "empty-reader", digest) as snapshot:
        assert snapshot.run == result.run
        assert snapshot.run.checks.source_records == snapshot.run.bronze_rows == snapshot.run.quarantine_rows == 0
        assert snapshot.run.outputs == snapshot.files == ()


@pytest.fixture
def prior(backend, tmp_path, local_lock_doubles, monkeypatch):
    from ingest import pipeline

    raw, digest = store(backend, tmp_path, "gzip", csv_bytes(ROWS), stem="prior")
    original = run(backend, raw, digest, run_id="prior-run").run
    publish = Mock(side_effect=AssertionError("실패 전에 게시 호출"))
    monkeypatch.setattr(pipeline, "publish_bronze_run", publish)
    yield raw, digest

    publish.assert_not_called()
    assert read_bronze_run(backend, "fixture-run") is None
    assert active_bronze_run(backend, digest) == original
    assert backend.list_versions("bronze_real", "event_date=2019-10-01") == ["prior-run"]
    with reading_bronze_snapshot(backend, "prior-reader", digest) as snapshot:
        assert snapshot.run == original
        assert all(path.is_file() for files in snapshot.files for path in files)


@pytest.mark.parametrize(("kind", "failure", "error", "match"), [
    ("zip", "crc", zipfile.BadZipFile, "CRC"),
    ("gzip", "crc", ValueError, "incorrect data check"),
    ("zip", "header", ValueError, "CSV header"),
    ("gzip", "quote", csv.Error, "unexpected end of data"),
    ("gzip", "sha", RawIntegrityError, "SHA-256"),
    ("zip", "limit", ValueError, "declared uncompressed size"),
    ("gzip", "limit", ValueError, "actual uncompressed bytes"),
])
def test_input_failure_never_publishes(backend, tmp_path, prior, monkeypatch, kind, failure, error, match):
    from ingest import pipeline

    payload = csv_bytes(ROWS)
    if failure == "crc":
        # CRC 오류가 돌아오기 전에 중간 배치가 기록될 만큼 끝 쪽 입력을 늘린다.
        payload += b"extra," + b"x" * 24_576 + b"\r\n"
    elif failure == "header":
        payload = csv_bytes(ROWS, ["wrong", *HEADER[1:]])
    elif failure == "quote":
        payload += b'"unclosed'
    raw, digest = store(backend, tmp_path, kind, payload, bad_crc=failure == "crc")
    requested_digest = "0" * 64 if failure == "sha" else digest
    limits = {"max_uncompressed_bytes": 1} if failure == "limit" else {}
    final = Mock(side_effect=AssertionError("입력 정상 종료 전 최종 writer 호출"))
    monkeypatch.setattr(pipeline, "write_bronze_staging", final)

    with pytest.raises(error, match=match):
        run(backend, raw, requested_digest, **limits)

    final.assert_not_called()
    assert active_bronze_run(backend, digest) == (
        read_bronze_run(backend, "prior-run") if digest == prior[1] else None
    )
    if failure == "crc":
        stage = backend.data / "_staging" / "fixture-run" / "bronze_real" / f"source_file_id={digest}"
        assert (stage / "part-000000.parquet").is_file()


def test_raw_change_at_exit_stops_before_intermediate_read(backend, prior, monkeypatch):
    from ingest import pipeline

    raw, digest = prior
    open_gzip = pipeline.open_gzip_csv
    list_files = Mock(side_effect=AssertionError("raw 정상 종료 전 중간 읽기"))
    monkeypatch.setattr(pipeline, "list_staging_parquets", list_files)

    @contextmanager
    def change_after_archive(*args, **kwargs):
        with open_gzip(*args, **kwargs) as stream:
            yield stream
        with raw.open("ab") as sink:
            sink.write(b"fixture change")

    monkeypatch.setattr(pipeline, "open_gzip_csv", change_after_archive)
    with pytest.raises(RawIntegrityError, match="SHA-256"):
        run(backend, raw, digest)
    list_files.assert_not_called()


def test_partial_csv_consumption_stops_before_intermediate_read(backend, tmp_path, monkeypatch):
    from ingest import pipeline
    from ingest.intermediate import IntermediateStageResult

    raw, digest = store(backend, tmp_path, "gzip", csv_bytes(ROWS))
    list_files, publish = Mock(), Mock()

    def stop_early(backend, run_id, source_file_id, records, **kwargs):
        next(records)
        return IntermediateStageResult(row_count=1, file_count=1)

    monkeypatch.setattr(pipeline, "stage_records", stop_early)
    monkeypatch.setattr(pipeline, "list_staging_parquets", list_files)
    monkeypatch.setattr(pipeline, "publish_bronze_run", publish)
    with pytest.raises(ValueError, match="전체 CSV"):
        run(backend, raw, digest)
    list_files.assert_not_called()
    publish.assert_not_called()


@pytest.mark.parametrize("when", ["initial", "intermediate", "final"])
def test_run_budget_checks_data_disk_before_raw_and_after_batches(backend, prior, monkeypatch, when):
    from ingest import pipeline

    raw, digest = prior
    original = pipeline.check_run_budget
    actual_disk_usage = run_budget.shutil.disk_usage
    reached = []
    raw_opens = []
    raw_context = pipeline.open_raw_container

    def check(backend, run_id, **kwargs):
        expected = tuple(kwargs["expected_partitions"])
        phase = "initial" if not expected else "intermediate" if len(expected) == 1 else "final"
        reached.append(phase)
        with monkeypatch.context() as patch:
            if phase == when:
                def unavailable(path):
                    assert path == backend.data
                    return SimpleNamespace(free=0)

                patch.setattr(run_budget.shutil, "disk_usage", unavailable)
            else:
                assert run_budget.shutil.disk_usage is actual_disk_usage
            return original(backend, run_id, **kwargs)

    def observe_raw(*args):
        assert reached == ["initial"]
        raw_opens.append(True)
        return raw_context(*args)

    monkeypatch.setattr(pipeline, "check_run_budget", check)
    monkeypatch.setattr(pipeline, "open_raw_container", observe_raw)

    with pytest.raises(ValueError, match="가용 디스크"):
        run(backend, raw, digest, min_free_bytes=1)

    assert reached[-1] == when
    assert len(raw_opens) == (when != "initial")


@pytest.mark.parametrize("when", ["intermediate", "final"])
def test_budget_rejects_positive_partition_when_file_disappears(backend, prior, monkeypatch, when):
    from ingest import pipeline

    raw, digest = prior
    original = pipeline.check_run_budget

    def remove(backend, run_id, **kwargs):
        expected = tuple(kwargs["expected_partitions"])
        if expected and (len(expected) == 1) == (when == "intermediate"):
            dataset, partition = expected[-1]
            stage = backend.data / "_staging" / run_id / dataset / partition
            (stage / "part-000000.parquet").unlink()
        return original(backend, run_id, **kwargs)

    monkeypatch.setattr(pipeline, "check_run_budget", remove)

    with pytest.raises(FileNotFoundError, match="예상 run 산출물 파일"):
        run(backend, raw, digest)


def test_output_limit_rejects_measured_parquet_size(backend, prior):
    raw, digest = prior
    with pytest.raises(ValueError, match="출력량"):
        run(backend, raw, digest, max_output_bytes=1)
    stage = backend.data / "_staging" / "fixture-run" / "bronze_real" / f"source_file_id={digest}"
    assert (stage / "part-000000.parquet").stat().st_size > 1


def test_intermediate_reader_rejects_unlisted_parquet(backend, prior, monkeypatch):
    from ingest import pipeline

    raw, digest = prior
    raw_context = pipeline.open_raw_container

    @contextmanager
    def add_file(*args):
        with raw_context(*args) as source:
            yield source
        stage = backend.data / "_staging" / "fixture-run" / "bronze_real" / f"source_file_id={digest}"
        (stage / "part-000003.parquet").write_bytes((stage / "part-000000.parquet").read_bytes())

    monkeypatch.setattr(pipeline, "open_raw_container", add_file)

    with pytest.raises(ValueError, match="file_count"):
        run(backend, raw, digest)


def test_intermediate_row_count_must_match_final_writer(backend, prior, monkeypatch):
    from ingest import pipeline

    raw, digest = prior
    stage = pipeline.stage_records

    def wrong_total(*args, **kwargs):
        result = stage(*args, **kwargs)
        return replace(result, row_count=result.row_count + 1)

    monkeypatch.setattr(pipeline, "stage_records", wrong_total)
    gate = Mock(side_effect=AssertionError("행 수 대조 실패 뒤 게이트 실행"))
    monkeypatch.setattr(pipeline, "validate_split_staging", gate)
    with pytest.raises(ValueError, match="중간 Parquet와 최종 writer의 행 수"):
        run(backend, raw, digest)
    gate.assert_not_called()


def test_duckdb_rejects_duplicate_event_id_across_partitions(backend, prior, monkeypatch):
    from ingest import pipeline

    raw, digest = prior
    gate = pipeline.validate_split_staging

    def corrupt_before_gate(backend, run_id, source, **kwargs):
        path = (backend.data / "_staging" / run_id / "bronze_real" /
                "event_date=2019-11-01" / "part-000000.parquet")
        with pq.ParquetFile(path) as parquet:
            table = parquet.read()
        column = table.schema.get_field_index("source_event_id")
        duplicate = sha256(f"{digest}:1".encode()).hexdigest()
        table = table.set_column(column, table.schema.field(column), pa.array([duplicate]))
        pq.write_table(table, path)
        return gate(backend, run_id, source, **kwargs)

    monkeypatch.setattr(pipeline, "validate_split_staging", corrupt_before_gate)
    with pytest.raises(ValueError, match="source_event_id.*중복"):
        run(backend, raw, digest)


def test_duckdb_memory_limit_failure_never_publishes(backend, prior):
    raw, digest = prior
    with pytest.raises(duckdb.OutOfMemoryException):
        run(backend, raw, digest, memory_limit_bytes=1, max_spill_bytes=0)


def test_final_batch_crosses_output_limit_at_run_budget_checkpoint(backend, prior, monkeypatch):
    from ingest import pipeline

    raw, digest = prior
    intermediate = backend.data / "_staging" / "prior-run" / "bronze_real" / f"source_file_id={digest}"
    intermediate_bytes = sum(path.stat().st_size for path in intermediate.iterdir())
    with reading_bronze_snapshot(backend, "limit-reader", digest) as snapshot:
        first_bronze_bytes = snapshot.files[0][0].stat().st_size
    # 첫 최종 배치의 날짜 파일까지는 맞고 격리 파일까지 닫으면 상한을 넘는다.
    budget = intermediate_bytes + first_bronze_bytes
    original = pipeline.check_run_budget
    checks = []

    def observe(backend, run_id, **kwargs):
        checks.append(tuple(kwargs["expected_partitions"]))
        return original(backend, run_id, **kwargs)

    monkeypatch.setattr(pipeline, "check_run_budget", observe)

    with pytest.raises(ValueError, match="출력량"):
        run(backend, raw, digest, max_output_bytes=budget)

    assert set(checks[-1]) == {
        ("bronze_real", f"source_file_id={digest}"), ("bronze_real", "event_date=2019-10-01"),
        ("quarantine_bronze_split", f"source_file_id={digest}"),
    }


def test_baseline_change_during_gate_rejects_stale_run(backend, tmp_path, local_lock_doubles, monkeypatch):
    from ingest import pipeline
    from ingest.run_execution import ExecutionState, RunExecutionError

    raw, digest = store(backend, tmp_path, "zip", csv_bytes(ROWS))
    original = run(backend, raw, digest, "original").run
    gate, publish = pipeline.validate_split_staging, pipeline.publish_bronze_run
    executions, winners = [], []

    def activate_during_gate(backend, run_id, source, **kwargs):
        checked = gate(backend, run_id, source, **kwargs)
        if run_id == "stale":
            assert active_bronze_run(backend, digest) == original
            winners.append(run(backend, raw, digest, "winner").run)
        return checked

    def capture(*args, execution, **kwargs):
        if execution.run_id == "stale":
            executions.append(execution)
        return publish(*args, execution=execution, **kwargs)

    monkeypatch.setattr(pipeline, "validate_split_staging", activate_during_gate)
    monkeypatch.setattr(pipeline, "publish_bronze_run", capture)
    with pytest.raises(BronzePublishError) as caught:
        run(backend, raw, digest, "stale")

    assert caught.value.state is ActivationState.NOT_ACTIVATED
    assert isinstance(caught.value.__cause__, RunExecutionError)
    assert "기준값" in str(caught.value.__cause__)
    assert len(executions) == 1
    assert executions[0].state is ExecutionState.ABORTED
    assert len(winners) == 1
    with reading_bronze_snapshot(backend, "baseline-reader", digest) as snapshot:
        assert snapshot.run == winners[0]
        assert all(path.is_file() for files in snapshot.files for path in files)
    assert local_lock_doubles == []


def test_actual_publication_failure_cannot_retry_same_execution(
    backend, tmp_path, local_lock_doubles, monkeypatch,
):
    from ingest import pipeline
    from ingest.run_execution import ExecutionState, RunExecutionError
    from lake_io import bronze_runs

    raw, digest = store(backend, tmp_path, "zip", csv_bytes(ROWS))
    original = run(backend, raw, digest, "original").run
    publish, move = pipeline.publish_bronze_run, backend._publish
    calls, publications = [], []
    error = OSError("synthetic failure between partition publications")
    replace_pointer = Mock(side_effect=AssertionError("실패 실행의 포인터 교체 시도"))

    def fail_after_move(*args, **kwargs):
        calls.append(args)
        if len(calls) == 2:
            raise error
        return move(*args, **kwargs)

    def capture(*args, **kwargs):
        publications.append((args, kwargs))
        return publish(*args, **kwargs)

    monkeypatch.setattr(backend, "_publish", fail_after_move)
    monkeypatch.setattr(pipeline, "publish_bronze_run", capture)
    monkeypatch.setattr(bronze_runs._Activation, "replace", replace_pointer)
    with pytest.raises(BronzePublishError) as caught:
        run(backend, raw, digest, "failed")

    assert caught.value.state is ActivationState.NOT_ACTIVATED
    assert caught.value.__cause__ is error
    assert len(publications) == 1
    args, kwargs = publications[0]
    assert kwargs["execution"].state is ExecutionState.ABORTED
    with pytest.raises(RunExecutionError):
        publish(*args, **kwargs)
    replace_pointer.assert_not_called()
    assert len(calls) == 2
    assert read_bronze_run(backend, "failed") is None
    assert active_bronze_run(backend, digest) == original
    assert local_lock_doubles == []
