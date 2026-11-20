"""bronze 분할의 불변 run 기록과 원본별 활성 스냅샷을 관리한다."""
from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import ExitStack, contextmanager
from dataclasses import asdict, dataclass, field
from datetime import date
from enum import Enum
import json
import os
from pathlib import Path
import re
import uuid

from .local import (
    BRONZE_SPLIT_LOCK,
    LocalBackend,
    Manifest,
    ManifestError,
    _check_name,
    _fsync_dir,
    _read_metadata,
    _validate_file_entries,
)
from .lock import PartitionLock

_SHA = re.compile(r"[0-9a-f]{64}")
_BRONZE = "bronze_real"
_QUARANTINE = "quarantine_bronze_split"


class BronzeOwnershipError(ManifestError):
    """다른 원본의 활성 run이 요청 날짜를 이미 소유한다."""

    def __init__(self, partitions: set[str]):
        self.partitions = tuple(sorted(partitions))
        super().__init__(f"다른 원본의 활성 날짜와 충돌: {', '.join(self.partitions)}")


@dataclass(frozen=True, slots=True)
class BronzeChecks:
    """분할 호출자가 완료한 전체 입력 검사와 원본 레코드 수."""

    source_records: int
    crc_ok: bool
    csv_structure_ok: bool
    header_ok: bool
    event_ids_unique: bool


@dataclass(frozen=True, slots=True)
class BronzeFile:
    path: str
    bytes: int
    sha256: str


@dataclass(frozen=True, slots=True)
class BronzeOutput:
    dataset: str
    partition: str
    version: str
    files: tuple[BronzeFile, ...]
    rows: int


@dataclass(frozen=True, slots=True)
class BronzeRun:
    run_id: str
    source_file_id: str
    outputs: tuple[BronzeOutput, ...]
    bronze_rows: int
    quarantine_rows: int
    checks: BronzeChecks
    row_total_verified: bool


@dataclass(frozen=True, slots=True)
class BronzeSnapshot:
    """고정한 run과 같은 순서의 파티션별 파일 경로."""

    run: BronzeRun
    files: tuple[tuple[Path, ...], ...]


def _sha(value: object) -> bool:
    return type(value) is str and _SHA.fullmatch(value) is not None


def _metadata_path(backend: LocalBackend, directory: str, key: str) -> Path:
    _check_name(key)
    return backend._data_path(backend.data / "_manifests" / directory / f"{key}.json")


@contextmanager
def _prepared_json(path: Path, value: dict, diagnostics: list[BaseException]) -> Iterator[Path]:
    # data는 이미 초기화되어 있어야 한다. 새 메타데이터 디렉터리의
    # 이름도 상위 디렉터리에 동기화해 예약과 포인터의 경로를 남긴다.
    namespace = path.parent.parent
    namespace.mkdir(exist_ok=True)
    path.parent.mkdir(exist_ok=True)
    _fsync_dir(namespace.parent)
    _fsync_dir(namespace)
    temporary = path.with_name(f".{uuid.uuid4().hex}.tmp")
    stream = temporary.open("x", encoding="utf-8")
    try:
        with stream:
            json.dump(value, stream)
            stream.flush()
            os.fsync(stream.fileno())
        yield temporary
    finally:
        try:
            temporary.unlink(missing_ok=True)
        except OSError as error:
            diagnostics.append(error)


def _write_immutable(path: Path, value: dict, diagnostics: list[BaseException]) -> None:
    with _prepared_json(path, value, diagnostics) as temporary:
        # 기존 예약과 manifest는 원자적으로 덮어쓰기를 거부한다.
        try:
            os.link(temporary, path)
        except FileExistsError as error:
            raise ManifestError(f"이미 사용된 bronze run ID: {path.stem}") from error
        _fsync_dir(path.parent)


class ActivationState(Enum):
    CONFIRMED = "confirmed"
    NOT_ACTIVATED = "not_activated"
    UNKNOWN = "unknown"


@dataclass(frozen=True, slots=True)
class BronzePublishResult:
    run: BronzeRun
    diagnostics: tuple[BaseException, ...]
    state: ActivationState = field(init=False, default=ActivationState.CONFIRMED)


class BronzePublishError(ManifestError):
    """게시 실패의 원래 예외는 __cause__, 다른 오류는 diagnostics에 보존한다."""

    def __init__(self, run_id: str, state: ActivationState, diagnostics: list[BaseException]):
        self.run_id = run_id
        self.state = state
        self.diagnostics = tuple(diagnostics)
        super().__init__(f"bronze 게시 결과 {state.value} (run_id={run_id})")


@dataclass(slots=True)
class _Activation:
    attempted: bool = False
    replaced: bool = False

    def replace(self, temporary: Path, pointer: Path) -> None:
        self.attempted = True
        os.replace(temporary, pointer)
        self.replaced = True


def _totals(
    source_file_id: str, outputs: Mapping[tuple[str, str], int], checks: BronzeChecks
) -> tuple[int, int]:
    if not _sha(source_file_id):
        raise ManifestError("source_file_id는 소문자 SHA-256 hex 64자여야 함")
    if (type(checks) is not BronzeChecks or type(checks.source_records) is not int
            or checks.source_records < 0 or any(
                value is not True for value in
                (checks.crc_ok, checks.csv_structure_ok, checks.header_ok, checks.event_ids_unique)
            )):
        raise ManifestError("bronze 입력 전체 검사 미완료")
    bronze_rows, quarantine_rows = 0, 0
    for key, rows in outputs.items():
        if type(key) is not tuple or len(key) != 2:
            raise ManifestError("bronze 결과는 데이터셋과 파티션의 쌍이어야 함")
        dataset, partition = key
        if type(rows) is not int or rows < 1 or type(dataset) is not str or type(partition) is not str:
            raise ManifestError("bronze 결과 파티션과 양수 행 수가 필요함")
        if dataset == _BRONZE:
            day = partition.removeprefix("event_date=")
            try:
                valid = partition == f"event_date={date.fromisoformat(day).isoformat()}"
            except ValueError:
                valid = False
            if not valid:
                raise ManifestError("잘못된 bronze 날짜 파티션")
            bronze_rows += rows
        elif dataset == _QUARANTINE and partition == f"source_file_id={source_file_id}":
            quarantine_rows += rows
        else:
            raise ManifestError("허용되지 않는 bronze 결과 파티션")
    if bronze_rows + quarantine_rows != checks.source_records:
        raise ManifestError("원본 레코드 수와 bronze·격리 합계 불일치")
    return bronze_rows, quarantine_rows


def read_bronze_run(backend: LocalBackend, run_id: str) -> BronzeRun | None:
    """불변 run 이력을 읽는다. 파일 읽기는 활성 스냅샷 API를 사용한다."""
    raw = _read_metadata(_metadata_path(backend, "_bronze_runs", run_id))
    if raw is None:
        return None
    try:
        if type(raw["outputs"]) is not list:
            raise ManifestError("bronze 출력 목록 형식이 잘못됨")
        outputs = []
        for entry in raw["outputs"]:
            files = entry["files"]
            _validate_file_entries(files)
            outputs.append(BronzeOutput(**{**entry, "files": tuple(BronzeFile(**file) for file in files)}))
        run = BronzeRun(**{**raw, "checks": BronzeChecks(**raw["checks"]), "outputs": tuple(outputs)})
        counts = {(item.dataset, item.partition): item.rows for item in run.outputs}
        totals = _totals(run.source_file_id, counts, run.checks)
        if (run.run_id != run_id or len(counts) != len(run.outputs) or run.row_total_verified is not True
                or type(run.bronze_rows) is not int or type(run.quarantine_rows) is not int
                or (run.bronze_rows, run.quarantine_rows) != totals
                or any(item.version != run_id for item in run.outputs)):
            raise ManifestError("bronze run 메타데이터 불일치")
        return run
    except (TypeError, KeyError, ValueError) as error:
        raise ManifestError("잘못된 bronze run manifest") from error


def _active_id(backend: LocalBackend, source_file_id: str) -> str | None:
    if not _sha(source_file_id):
        raise ManifestError("source_file_id는 소문자 SHA-256 hex 64자여야 함")
    raw = _read_metadata(_metadata_path(backend, "_bronze_active", source_file_id))
    if raw is None:
        return None
    if (type(raw) is not dict or raw.keys() != {"run_id", "source_file_id"}
            or raw["source_file_id"] != source_file_id or type(raw["run_id"]) is not str):
        raise ManifestError("잘못된 bronze 활성 포인터")
    try:
        _check_name(raw["run_id"])
    except ValueError as error:
        raise ManifestError("잘못된 bronze 활성 run ID") from error
    return raw["run_id"]


def _load_active_run(backend: LocalBackend, source_file_id: str, run_id: str) -> BronzeRun:
    run = read_bronze_run(backend, run_id)
    if run is None or run.source_file_id != source_file_id:
        raise ManifestError("활성 bronze run manifest가 없거나 원본이 다름")
    return run


def active_bronze_run(backend: LocalBackend, source_file_id: str) -> BronzeRun | None:
    """원본의 현재 활성 run 메타데이터를 반환한다."""
    run_id = _active_id(backend, source_file_id)
    return None if run_id is None else _load_active_run(backend, source_file_id, run_id)


def _active_runs(backend: LocalBackend) -> Iterator[BronzeRun]:
    directory = backend._data_path(backend.data / "_manifests" / "_bronze_active")
    try:
        directory.lstat()
    except FileNotFoundError:
        # 첫 활성화 전에는 디렉터리가 없다. 이미 발견한 경로의 스캔 오류는 전파한다.
        return
    for entry in sorted(directory.iterdir()):
        # 진행 중이거나 강제 종료로 남은 임시 파일은 활성 포인터가 아니다.
        if re.fullmatch(r"\.[0-9a-f]{32}\.tmp", entry.name):
            continue
        if entry.suffix != ".json":
            raise ManifestError(f"활성 포인터 디렉터리의 잘못된 항목: {entry.name}")
        run = active_bronze_run(backend, entry.stem)
        if run is None:
            raise ManifestError("열거한 bronze 활성 포인터가 없음")
        yield run


def _active_versions(backend: LocalBackend, dataset: str, partition: str) -> set[str]:
    return {
        item.version
        for run in _active_runs(backend)
        for item in run.outputs
        if (item.dataset, item.partition) == (dataset, partition)
    }


def _enter_lock(stack: ExitStack, conninfo: str, key: tuple[str, str], diagnostics: list[BaseException]):
    lock_context = PartitionLock.connect(conninfo, *key)
    try:
        held = lock_context.__enter__()
    except BaseException:
        diagnostics.extend(getattr(lock_context, "cleanup_errors", ()))
        raise

    def release() -> None:
        try:
            lock_context.__exit__(None, None, None)
        except BaseException as error:
            diagnostics.extend(getattr(lock_context, "cleanup_errors", ()) or (error,))

    stack.callback(release)
    return held


def _check_ownership(backend: LocalBackend, source_file_id: str, counts: Mapping[tuple[str, str], int]) -> None:
    dates = {partition for dataset, partition in counts if dataset == _BRONZE}
    conflicts = {
        item.partition
        for run in _active_runs(backend)
        if run.source_file_id != source_file_id
        for item in run.outputs
        if item.dataset == _BRONZE and item.partition in dates
    }
    if conflicts:
        raise BronzeOwnershipError(conflicts)


def publish_bronze_run(
    backend: LocalBackend,
    run_id: str,
    source_file_id: str,
    *,
    outputs: Mapping[tuple[str, str], int],
    checks: BronzeChecks,
    conninfo: str,
    max_output_bytes: int,
    min_free_bytes: int,
    execution=None,
    split_gate_passed: bool = False,
) -> BronzePublishResult:
    """입력 context와 출력 writer가 종료된 단일 호출자가 게시한다.

    같은 run의 쓰기 및 spill 사용은 게시 진입 전에 끝나야 한다.
    이 호출은 종료될 때까지 모든 이동과 자원 측정을 순서대로 수행한다.
    월분할 호출자는 진행 중인 예약 실행과 실제 분할 게이트 결과를 넘긴다.
    """
    if execution is not None:
        # 대상 루트 자격은 잠금, 측정, 게시 메타데이터 접근에 앞서 확인한다.
        execution.require_backend(backend)

    def publish() -> BronzePublishResult:
        result = _publish_bronze_run(
            backend, run_id, source_file_id, outputs=outputs, checks=checks,
            conninfo=conninfo, max_output_bytes=max_output_bytes, min_free_bytes=min_free_bytes,
            execution=execution, split_gate_passed=split_gate_passed,
        )
        # 교체를 확인했어도 포인터 임시 파일과 잠금의 정리 오류는 실행을 중단시킨다.
        if execution is not None and result.diagnostics:
            execution.abort()
        return result

    return publish() if execution is None else execution.publish(publish)


def _publish_bronze_run(
    backend: LocalBackend,
    run_id: str,
    source_file_id: str,
    *,
    outputs: Mapping[tuple[str, str], int],
    checks: BronzeChecks,
    conninfo: str,
    max_output_bytes: int,
    min_free_bytes: int,
    execution,
    split_gate_passed: bool,
) -> BronzePublishResult:
    from ingest.run_execution import RunExecutionError

    from .run_budget import check_run_budget

    diagnostics: list[BaseException] = []
    try:
        if execution is not None and (
            execution.run_id != run_id or execution.source_file_id != source_file_id
        ):
            raise ManifestError("예약 실행과 bronze 게시의 run ID 또는 원본 ID 불일치")
        if backend.policy.mode != "real":
            raise ValueError("bronze 메타데이터 쓰기는 real 분할 정책만 허용함")
        if not isinstance(outputs, Mapping):
            raise ManifestError("bronze 출력은 파티션별 행 수 매핑이어야 함")
        counts = dict(outputs)
        bronze_rows, quarantine_rows = _totals(source_file_id, counts, checks)
        # 이미 알려진 게이트 거부는 후보 이동조차 허용하지 않는다(v14 게시 선행 조건).
        if execution is not None and split_gate_passed is not True:
            raise ManifestError("분할 게이트 통과 전에는 bronze를 게시할 수 없음")
        manifest_path = _metadata_path(backend, "_bronze_runs", run_id)
        reserved = _metadata_path(backend, "_bronze_run_ids", run_id) if execution is None else None
        partitions = tuple(sorted(counts))
        try:
            manifest_path.lstat()
        except FileNotFoundError:
            pass
        else:
            raise ManifestError(f"이미 사용된 bronze run ID: {run_id}")
        if reserved is not None:
            # 기존 호출자는 첫 잠금 전에 ID를 예약한다. 월분할 실행은 이미 예약을 보유한다.
            _write_immutable(reserved, {"source_file_id": source_file_id}, diagnostics)
    except Exception as error:
        if execution is not None:
            raise BronzePublishError(run_id, ActivationState.NOT_ACTIVATED, diagnostics) from error
        for cleanup_error in diagnostics:
            error.add_note(f"run ID 예약 정리 실패: {cleanup_error!r}")
        raise

    backend_error: RunExecutionError | None = None

    def require_backend() -> None:
        nonlocal backend_error
        if execution is not None:
            try:
                execution.require_backend(backend)
            except RunExecutionError as error:
                backend_error = error
                raise

    def publish_step(operation):
        if execution is None:
            return operation()

        def write():
            require_backend()
            result = operation()
            require_backend()
            return result

        return execution.publish(write)

    def check_budget() -> None:
        require_backend()
        check_run_budget(
            backend, run_id, expected_partitions=partitions, spill_paths=(),
            max_output_bytes=max_output_bytes, min_free_bytes=min_free_bytes,
        )
        require_backend()

    activation = _Activation()
    state = ActivationState.NOT_ACTIVATED
    primary = None
    run = None
    with ExitStack() as locks:
        try:
            require_backend()
            global_lock = _enter_lock(locks, conninfo, BRONZE_SPLIT_LOCK, diagnostics)
            backend._require_lock(global_lock, *BRONZE_SPLIT_LOCK)
            _check_ownership(backend, source_file_id, counts)
            held = {key: _enter_lock(locks, conninfo, key, diagnostics) for key in partitions}

            def check_locks() -> None:
                backend._require_lock(global_lock, *BRONZE_SPLIT_LOCK)
                for key, lock in held.items():
                    backend._require_lock(lock, *key)

            check_budget()
            published = []
            for dataset, partition in partitions:
                rows = counts[dataset, partition]
                manifest = publish_step(lambda: backend._publish(
                    dataset, partition, run_id, lock=held[dataset, partition], global_lock=global_lock,
                    source_file_id=source_file_id, row_count=rows,
                ))
                check_budget()
                files = tuple(BronzeFile(**file) for file in manifest.files)
                published.append(BronzeOutput(dataset, partition, manifest.version, files, rows))

            run = BronzeRun(run_id, source_file_id, tuple(published), bronze_rows, quarantine_rows, checks, True)
            check_locks()
            publish_step(lambda: _write_immutable(manifest_path, asdict(run), diagnostics))
            if execution is not None and diagnostics:
                raise diagnostics[0]
            require_backend()
            pointer = _metadata_path(backend, "_bronze_active", source_file_id)
            with _prepared_json(pointer, {"run_id": run_id, "source_file_id": source_file_id}, diagnostics) as tmp:
                def replace_pointer() -> None:
                    # 기준값 콜백까지 끝난 뒤 실제 교체 바로 앞에서 대상을 확인한다.
                    require_backend()
                    activation.replace(tmp, pointer)
                    _fsync_dir(pointer.parent)

                if execution is None:
                    check_budget()
                    check_locks()
                    replace_pointer()
                else:
                    def verify_locks() -> bool:
                        check_locks()
                        require_backend()
                        return True

                    def verify_budget() -> bool:
                        check_budget()
                        # 자원 검사 도중 상실한 잠금도 교체 전에 확인한다.
                        check_locks()
                        require_backend()
                        return True

                    require_backend()
                    manifest_verified = read_bronze_run(backend, run_id) == run
                    require_backend()
                    execution.attempt_activation(
                        replace_pointer,
                        input_validated=all(value is True for value in (
                            checks.crc_ok, checks.csv_structure_ok, checks.header_ok,
                            checks.event_ids_unique, run.row_total_verified,
                        )),
                        split_gate_passed=split_gate_passed,
                        partitions_published=tuple(
                            (item.dataset, item.partition) for item in run.outputs
                        ) == partitions,
                        manifest_verified=manifest_verified,
                        verify_locks=verify_locks,
                        verify_budget=verify_budget,
                    )
            state = ActivationState.CONFIRMED
        except Exception as error:
            if execution is not None:
                execution.abort()
            primary = error
            if activation.replaced:
                state = ActivationState.CONFIRMED
            elif activation.attempted:
                state = ActivationState.UNKNOWN
                try:
                    observed = _active_id(backend, source_file_id)
                    if observed == run_id:
                        state = ActivationState.CONFIRMED
                    else:
                        diagnostics.append(ManifestError(f"재조회한 활성 run ID: {observed!r}"))
                except Exception as lookup_error:
                    diagnostics.append(lookup_error)
            if state is ActivationState.CONFIRMED:
                diagnostics.insert(0, error)

    if primary is not None and primary is backend_error:
        # 잠금 해제까지 모은 정리 오류는 원문 없이 원래 자격 오류에 따로 남긴다.
        for cleanup_error in diagnostics:
            primary.add_note(f"bronze 게시 정리 실패: {type(cleanup_error).__name__}")
        raise primary

    if state is ActivationState.CONFIRMED:
        assert run is not None
        return BronzePublishResult(run, tuple(diagnostics))
    raise BronzePublishError(run_id, state, diagnostics) from primary


@contextmanager
def reading_bronze_snapshot(
    backend: LocalBackend, reader_id: str, source_file_id: str, *, verify: bool = True
) -> Iterator[BronzeSnapshot]:
    """활성 run의 정확한 버전을 모두 pin한 뒤 재확인하고 파일을 제공한다."""
    _check_name(reader_id)
    for _ in range(backend.PIN_RETRIES):
        run = active_bronze_run(backend, source_file_id)
        if run is None:
            raise ManifestError("활성 bronze run이 없음")
        manifests = tuple(
            Manifest(item.dataset, item.partition, item.version, [asdict(file) for file in item.files],
                     0, run.source_file_id, item.rows)
            for item in run.outputs
        )
        with ExitStack() as pins:
            try:
                for manifest in manifests:
                    token = backend.pin_version(reader_id, manifest)
                    pins.callback(backend.unpin, reader_id, manifest, token)
            except FileNotFoundError:
                if _active_id(backend, source_file_id) != run.run_id:
                    continue
                raise
            # 포인터가 바뀌었으면 현재 시도의 pin을 전부 해제한 뒤 새 run을 읽는다.
            if _active_id(backend, source_file_id) != run.run_id:
                continue
            files = tuple(tuple(backend.files_of(manifest, verify=verify)) for manifest in manifests)
            yield BronzeSnapshot(run, files)
            return
    raise ManifestError("활성 bronze run이 계속 바뀌어 pin 실패")
