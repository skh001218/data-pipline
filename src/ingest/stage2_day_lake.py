"""보호된 bronze 하루를 최소 silver로 변환해 lake에 게시한다."""

from collections import Counter
from contextlib import ExitStack
from dataclasses import asdict, replace
from datetime import date
from pathlib import Path
from typing import TypedDict

import pyarrow as pa
import pyarrow.parquet as pq

from ingest import silver
from ingest.identity import source_event_id
from lake_io import DatasetPolicy, LocalBackend, ManifestError, PartitionLock
from lake_io.staging_reader import list_staging_parquets, validate_staging_name


_DATASETS = ("silver_events", "quarantine_silver")
_ALLOWED_EVENT_TYPES = frozenset({"view", "cart", "purchase"})


class SilverDayBackend(LocalBackend):
    """호출자가 관리하는 전용 잠금 연결과 기존 lake 백엔드를 묶는다."""

    def __init__(self, root: str | Path, *, policy: DatasetPolicy, lock_connection):
        super().__init__(root, policy=policy)
        self.lock_connection = lock_connection


class SilverDayPublication(TypedDict):
    """이어지는 COPY에 사용할 동일 silver 행과 게시 영수증이다."""

    silver: silver.SilverResult
    receipt: dict


class SilverDayPublicationError(RuntimeError):
    """중단 단계와 관측한 데이터셋별 게시 상태를 보존한다."""

    def __init__(self, receipt: dict):
        self.receipt = receipt
        super().__init__(f"하루치 silver 게시 중단 ({receipt['stage']})")


def _footer(path: Path, expected_rows: int) -> pa.Schema:
    """Parquet footer의 행 수와 Arrow 스키마를 확인한다."""
    with pq.ParquetFile(path) as parquet:
        if parquet.metadata.num_rows != expected_rows:
            raise ManifestError("silver Parquet 행 수 불일치")
        return parquet.schema_arrow


def _observe_publish_error(backend, reader_id, dataset, partition, run_id, output):
    """게시 호출이 예외를 냈을 때 공개 읽기로 포인터 도달 여부를 관측한다."""
    try:
        with backend.reading(reader_id, dataset, partition, verify=False) as (manifest, _):
            if manifest.version == run_id:
                output.update(status="published", manifest=asdict(manifest))
            else:
                output["status"] = "not_published"
    except Exception:
        # 포인터를 확인하지 못했으면 게시 결과를 단정하지 않는다.
        pass


def _equivalence_snapshot(backend, reader_id, partition, expected_run):
    """검증된 public 읽기 안에서 행 수·정확 ID 집합·격리 이유만 메모리에 고정한다."""
    snapshot = {}
    for dataset in _DATASETS:
        with backend.reading(reader_id, dataset, partition, verify=True) as (manifest, files):
            if (manifest.dataset, manifest.partition, manifest.version) != (dataset, partition, expected_run):
                raise ManifestError("동등성 비교 버전이 고정 실행과 다릅니다")
            ids, reasons, count = set(), Counter(), 0
            columns = ["source_event_id"] + (["reason_code"] if dataset == "quarantine_silver" else [])
            for path in files:
                with pq.ParquetFile(path) as parquet:
                    for batch in parquet.iter_batches(batch_size=65536, columns=columns, use_threads=False):
                        for row in batch.to_pylist():
                            event_id = row["source_event_id"]
                            if not isinstance(event_id, str) or not event_id or event_id in ids:
                                raise ManifestError("동등성 비교 ID가 없거나 중복입니다")
                            ids.add(event_id)
                            count += 1

                            if dataset == "quarantine_silver":
                                reason = row["reason_code"]
                                if not isinstance(reason, str) or not reason:
                                    raise ManifestError("격리 사유가 없습니다")
                                reasons[reason] += 1
            snapshot[dataset] = (count, ids, reasons)
    return snapshot


def _compare_equivalence(before, after):
    """ID 자체를 영수증에 노출하지 않고 모든 필수 비교의 참·거짓을 기록한다."""
    return {
        dataset: {
            "prior_rows": before[dataset][0], "new_rows": after[dataset][0],
            "row_count_equal": before[dataset][0] == after[dataset][0],
            "source_event_id_set_equal": before[dataset][1] == after[dataset][1],
            "quarantine_reason_counts_equal": before[dataset][2] == after[dataset][2],
        }
        for dataset in _DATASETS
    }


def publish_silver_day(
    backend: SilverDayBackend,
    *,
    reader_id: str,
    source_file_id: str,
    expected_run_id: str,
    run_id: str,
    day: date | str,
    expected_input_count: int | None = None,
    equivalence_prior_run: str | None = None,
    prepared_validator=None,
) -> SilverDayPublication:
    """두 게시를 각각 확인하고 변환에 사용한 결과 객체를 그대로 반환한다."""
    outputs = {
        dataset: {"status": "not_published", "verified": False, "row_count": None, "manifest": None}
        for dataset in _DATASETS
    }
    receipt = {"stage": "validate_input", "bronze_verified": False, "datasets": outputs}
    try:
        for name in (reader_id, expected_run_id, run_id):
            validate_staging_name(name)
        if equivalence_prior_run is not None:
            validate_staging_name(equivalence_prior_run)
            if equivalence_prior_run == run_id:
                raise ValueError("이전 비교 버전과 새 run이 같습니다")
            receipt["equivalence"] = {"status": "not_started", "prior_run": equivalence_prior_run}
        source_event_id(source_file_id, 1)
        if isinstance(day, str):
            day = date.fromisoformat(day)
        if type(day) is not date:
            raise ValueError("UTC 날짜가 필요합니다")
        if expected_input_count is not None and (
            type(expected_input_count) is not int or expected_input_count < 0
        ):
            raise ValueError("기대 입력 행 수는 음이 아닌 정수여야 합니다")
        receipt.update(
            run_id=run_id, day=day.isoformat(), source_file_id=source_file_id,
            expected_run_id=expected_run_id, expected_input_count=expected_input_count,
        )
        partition = f"event_date={day.isoformat()}"

        receipt["stage"] = "read_bronze"
        bronze = silver.read_bronze_day(
            backend, reader_id=reader_id, source_file_id=source_file_id,
            expected_run_id=expected_run_id, day=day,
        )
        receipt.update(
            bronze_run_id=bronze.run_id, bronze_version=bronze.version, bronze_verified=True,
            counts={"input": bronze.input_count},
        )
        receipt["stage"] = "input_count"
        if expected_input_count is not None and expected_input_count != bronze.input_count:
            raise ManifestError("bronze D 입력 행 수 불일치")

        receipt["stage"] = "prepare_silver"
        # 검증을 마친 원본 전체에서 재전송을 포함한 필드별 결측을 소비 전에 집계한다.
        bronze = replace(bronze, original_field_missing_counts={
            field: sum(silver._is_missing(row.get(field)) for row in bronze.rows)
            for field in silver._ORIGINAL_FIELDS
        })
        result = silver.prepare_silver_rows(
            bronze.rows, day=day, allowed_event_types=_ALLOWED_EVENT_TYPES, consume_rows=True,
        )
        if not bronze.input_count == result.input_count == (
            result.silver_count + result.quarantine_count + result.retransmission_count
        ):
            raise ManifestError("silver 분류 집계 불일치")
        if prepared_validator is not None:
            # 수치 품질 정책은 새 파일·포인터를 만들기 전에 판단한다.
            receipt["stage"] = "quality_gate"
            receipt["quality_gate"] = prepared_validator(backend, reader_id, day, bronze, result)
            if receipt["quality_gate"]["status"] != "passed":
                raise ManifestError("게시 전 수치 품질 gate 차단")
        del bronze
        receipt["counts"].update(
            silver=result.silver_count, quarantine=result.quarantine_count,
            retransmission=result.retransmission_count,
        )
        receipt["quality_summary"] = {
            "quality_flag_counts": dict(Counter(
                flag for row in result.silver_rows for flag in row["quality_flags"]
            )),
            "quarantine_reason_counts": dict(result.quarantine_reason_counts),
        }
        outputs["silver_events"]["row_count"] = result.silver_count
        outputs["quarantine_silver"]["row_count"] = result.quarantine_count

        receipt["stage"] = "acquire_locks"
        with ExitStack() as stack:
            locks = {
                dataset: stack.enter_context(PartitionLock(backend.lock_connection, dataset, partition))
                for dataset in _DATASETS
            }
            receipt["stage"] = "preflight"
            for dataset, lock in locks.items():
                lock.assert_held()
                if run_id in backend.list_versions(dataset, partition):
                    raise ManifestError("같은 run의 silver 버전이 이미 존재합니다")
                list_staging_parquets(backend, run_id, dataset, {})

            # 두 게시 잠금을 잡은 상태에서 활성 이전본을 고정한다. 포인터 변경 후 다시 잡지 않는다.
            if equivalence_prior_run is not None:
                receipt["stage"] = "equivalence_baseline"
                before = _equivalence_snapshot(backend, reader_id, partition, equivalence_prior_run)
                receipt["equivalence"]["status"] = "baseline_fixed"

            receipt["stage"] = "write_candidates"
            paths = silver.write_silver_candidates(backend, run_id=run_id, day=day, result=result)
            receipt["stage"] = "validate_candidates"
            schemas = {}
            sizes = {}
            for dataset, output in outputs.items():
                candidate, = list_staging_parquets(
                    backend, run_id, dataset, {partition: 1},
                )[partition]
                if candidate.path != paths[dataset]:
                    raise ManifestError("silver 후보 파일의 경로 불일치")
                schemas[dataset] = _footer(candidate.path, output["row_count"])
                sizes[dataset] = candidate.size

            for dataset, output in outputs.items():
                receipt["stage"] = f"publish_{dataset}"
                output["status"] = "unknown"
                try:
                    manifest = backend.publish(dataset, partition, run_id, lock=locks[dataset])
                except Exception:
                    _observe_publish_error(backend, reader_id, dataset, partition, run_id, output)
                    raise
                output.update(status="published", manifest=asdict(manifest))

                receipt["stage"] = f"verify_{dataset}"
                with backend.reading(reader_id, dataset, partition) as (published, files):
                    if (published != manifest
                            or (published.dataset, published.partition, published.version)
                            != (dataset, partition, run_id)
                            or len(files) != 1
                            or published.files[0]["path"] != paths[dataset].name
                            or published.files[0]["bytes"] != sizes[dataset]):
                        raise ManifestError("silver 게시 manifest 불일치")
                    if not _footer(files[0], output["row_count"]).equals(
                        schemas[dataset], check_metadata=True,
                    ):
                        raise ManifestError("silver 게시 Parquet 스키마 불일치")
                output["verified"] = True
            if equivalence_prior_run is not None:
                receipt["stage"] = "equivalence_compare"
                after = _equivalence_snapshot(backend, reader_id, partition, run_id)
                checks = _compare_equivalence(before, after)
                passed = all(
                    row[key] for row in checks.values()
                    for key in ("row_count_equal", "source_event_id_set_equal", "quarantine_reason_counts_equal")
                )
                receipt["equivalence"].update(status="passed" if passed else "hold", datasets=checks)
                del before, after
                if not passed:
                    raise ManifestError("재게시 silver 동등성 불일치")
            receipt["stage"] = "release_locks"
        receipt["stage"] = "complete"
        return {"silver": result, "receipt": receipt}
    except Exception:
        # 저장소 및 변환 예외에는 원본 값이나 연결 정보가 들어갈 수 있다.
        pass
    raise SilverDayPublicationError(receipt) from None
