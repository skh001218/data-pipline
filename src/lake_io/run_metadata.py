"""기획서 6.1a의 분할 run 메타데이터 저장소."""

from datetime import date
import json
import os
from pathlib import Path
import re
import stat
from uuid import uuid4

from .local import LocalBackend, ManifestError, PathEscapeError, _NAME, _fsync_dir

_BRONZE = "bronze_real"
_QUARANTINE = "quarantine_bronze_split"
_SHA256 = re.compile(r"[0-9a-f]{64}")
_ACTIVE_TEMP = re.compile(r"\.[0-9a-f]{64}\.json\.[0-9a-f]{32}\.tmp")


def _require_split_writer(backend: LocalBackend) -> None:
    """고정된 backend 정책에서 real 분할 메타데이터 쓰기를 확인한다."""
    if backend.policy.mode != "real":
        raise ValueError("분할 run 메타데이터는 real 정책에서만 쓸 수 있습니다")
    backend.policy.validate_write("publish", _BRONZE)


def _check_component(name: object) -> None:
    """경로 한 칸에 허용된 이름인지 전체 일치로 검사한다."""
    if type(name) is not str or _NAME.fullmatch(name) is None:
        raise PathEscapeError(f"허용되지 않는 run 메타데이터 경로 이름: {name!r}")


def _check_digest(value: object, label: str) -> None:
    """원본 식별자와 파일 해시의 정규 SHA-256 표기를 검사한다."""
    if type(value) is not str or _SHA256.fullmatch(value) is None:
        raise ManifestError(f"{label}는 소문자 SHA-256 hex 64자여야 합니다")


def _run_path(backend: LocalBackend, run_id: str) -> Path:
    """한 저장소에서 원본과 무관하게 같은 run ID를 같은 위치에 둔다."""
    _check_component(run_id)
    return backend._data_path(backend.data / "_manifests" / "_runs" / f"{run_id}.json")


def _check_fields(value: object, fields: set[str]) -> None:
    """필수 필드가 정확히 있는 JSON 객체인지 확인한다."""
    if type(value) is not dict or value.keys() != fields:
        raise ManifestError("run 메타데이터 객체의 필드가 계약과 일치하지 않습니다")


def _check_count(value: object, minimum: int) -> None:
    """불리언과 실수를 행 수 또는 바이트 수로 해석하지 않는다."""
    if type(value) is not int or value < minimum:
        raise ManifestError("run 메타데이터의 개수가 허용 범위의 정수가 아닙니다")


def _check_files(files: object) -> None:
    """게시 manifest 형식의 버전 상대경로와 파일 해시를 검사한다."""
    if type(files) is not list or not files:
        raise ManifestError("출력 파티션에는 하나 이상의 파일이 필요합니다")
    seen = set()
    for entry in files:
        if type(entry) is not dict or entry.keys() not in (
            {"path", "sha256"}, {"path", "sha256", "bytes"},
        ):
            raise ManifestError("run manifest 파일 항목의 필드가 올바르지 않습니다")
        path = entry["path"]
        if type(path) is not str:
            raise ManifestError("파일 경로는 문자열이어야 합니다")
        for component in path.split("/"):
            _check_component(component)
        if path in seen:
            raise ManifestError("run manifest 파일 목록에 중복 경로가 있습니다")
        seen.add(path)
        _check_digest(entry["sha256"], "파일 sha256")
        if "bytes" in entry:
            _check_count(entry["bytes"], 0)


def _check_partition(dataset: str, partition: str, source_file_id: str) -> None:
    """bronze 날짜와 해당 원본의 격리 파티션만 분할 결과로 받는다."""
    if dataset == _BRONZE:
        try:
            day = date.fromisoformat(partition.removeprefix("event_date="))
        except ValueError as exc:
            raise ManifestError("bronze 날짜 파티션이 올바르지 않습니다") from exc
        if partition == f"event_date={day.isoformat()}":
            return
    if dataset == _QUARANTINE and partition == f"source_file_id={source_file_id}":
        return
    raise ManifestError("분할 출력의 데이터셋 또는 파티션이 올바르지 않습니다")


def _check_manifest(manifest: dict) -> None:
    """식별자, 버전별 파일 목록과 원본·bronze·격리 행 수의 합계를 검사한다."""
    _check_fields(manifest, {
        "run_id", "source_file_id", "partitions", "quarantine_rows", "source_records",
        "totals_verified",
    })
    run_id, source = manifest["run_id"], manifest["source_file_id"]
    _check_component(run_id)
    _check_digest(source, "source_file_id")
    _check_count(manifest["quarantine_rows"], 0)
    _check_count(manifest["source_records"], 0)
    if type(manifest["partitions"]) is not list:
        raise ManifestError("run manifest 파티션은 목록이어야 합니다")

    seen = set()
    total_rows = quarantine_rows = 0
    for output in manifest["partitions"]:
        _check_fields(output, {"dataset", "partition", "version", "files", "rows"})
        dataset, partition, version = output["dataset"], output["partition"], output["version"]
        _check_component(dataset)
        _check_component(partition)
        _check_partition(dataset, partition, source)
        if type(version) is not str or version != run_id:
            raise ManifestError("게시 버전과 run_id가 일치하지 않습니다")
        if (dataset, partition) in seen:
            raise ManifestError("run manifest에 중복 파티션이 있습니다")
        seen.add((dataset, partition))
        rows = output["rows"]
        _check_count(rows, 1)
        _check_files(output["files"])
        total_rows += rows
        if dataset == _QUARANTINE:
            quarantine_rows += rows

    if (manifest["totals_verified"] is not True or manifest["source_records"] != total_rows
            or manifest["quarantine_rows"] != quarantine_rows):
        raise ManifestError("원본, bronze, 격리 행 수와 합계 검증 결과가 일치하지 않습니다")


def _json_object(pairs: list[tuple[str, object]]) -> dict:
    """중복 JSON 키가 앞선 식별자나 검증 결과를 가리지 못하게 한다."""
    result = {}
    for key, value in pairs:
        if key in result:
            raise ManifestError(f"run 메타데이터의 중복 JSON 키: {key}")
        result[key] = value
    return result


def _read_json(path: Path) -> dict | None:
    """누락만 None으로 표현하고 손상, 접근 실패와 특수 파일은 실패시킨다."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise ManifestError("run 메타데이터 경로가 일반 파일이 아닙니다")
        try:
            value = json.loads(stream.read().decode("utf-8"), object_pairs_hook=_json_object)
        except (ValueError, RecursionError) as exc:
            raise ManifestError(f"run 메타데이터 JSON이 손상되었습니다: {path.name}") from exc
        if type(value) is not dict:
            raise ManifestError(f"run 메타데이터는 JSON 객체여야 합니다: {path.name}")
        return value


def _write_json(backend: LocalBackend, path: Path, value: dict, *, replace: bool = False) -> None:
    """동기화한 임시 파일로 manifest는 새로 설치하고 활성 포인터는 교체한다."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = backend._data_path(path.with_name(f".{path.name}.{uuid4().hex}.tmp"))
    stream = tmp.open("x", encoding="utf-8")
    try:
        with stream:
            json.dump(value, stream, ensure_ascii=False, allow_nan=False)
            stream.flush()
            os.fsync(stream.fileno())
        backend._data_path(tmp)
        destination = backend._data_path(path)
        if replace:
            os.replace(tmp, destination)
        else:
            os.link(tmp, destination, follow_symlinks=False)
    finally:
        tmp.unlink(missing_ok=True)
    # 첫 기록에서 예약 디렉터리를 만든 경우에도 상위의 디렉터리 항목을 동기화한다.
    for directory in (path.parent, path.parent.parent, backend.data):
        _fsync_dir(backend._data_path(directory))


def write_run_manifest(backend: LocalBackend, manifest: dict) -> None:
    """검증된 분할 결과 목록을 기록하며 이미 존재하는 run ID는 거부한다."""
    _require_split_writer(backend)
    _check_manifest(manifest)
    _write_json(backend, _run_path(backend, manifest["run_id"]), manifest)


def read_run_manifest(
    backend: LocalBackend, run_id: str, *, source_file_id: str | None = None,
) -> dict | None:
    """run manifest의 형식 및 요청 식별자를 확인한다. 파일 자체의 해시는 계산하지 않는다."""
    if source_file_id is not None:
        _check_digest(source_file_id, "source_file_id")
    value = _read_json(_run_path(backend, run_id))
    if value is None:
        return None
    _check_manifest(value)
    if value["run_id"] != run_id or (
        source_file_id is not None and value["source_file_id"] != source_file_id
    ):
        raise ManifestError("요청과 run manifest의 식별자가 일치하지 않습니다")
    return value


def _active_root(backend: LocalBackend) -> Path:
    """원본별 활성 포인터 전용 경로를 반환한다."""
    return backend.data / "_manifests" / "_active"


def _active_path(backend: LocalBackend, source_file_id: str) -> Path:
    """원본 해시를 검증하고 활성 포인터 경로를 반환한다."""
    _check_digest(source_file_id, "source_file_id")
    return backend._data_path(_active_root(backend) / f"{source_file_id}.json")


def _require_target(backend: LocalBackend, source_file_id: str, run_id: str) -> None:
    """활성 포인터의 대상 manifest가 존재하고 두 식별자가 맞는지 확인한다."""
    if read_run_manifest(backend, run_id, source_file_id=source_file_id) is None:
        raise ManifestError(f"활성 포인터가 참조하는 run manifest가 없습니다: {run_id}")


def write_active_pointer(backend: LocalBackend, source_file_id: str, run_id: str) -> None:
    """참조를 검증하고 source별 활성 포인터를 원자 교체한다.

    호출자는 검증·게시·잠금 보유를 완료한 새 run에 대해 호출한다.
    교체 이후의 오류에서도 새 포인터가 보일 수 있으므로 호출자가 결과를 판정한다.
    """
    _require_split_writer(backend)
    path = _active_path(backend, source_file_id)
    _require_target(backend, source_file_id, run_id)
    _write_json(backend, path, {"source_file_id": source_file_id, "run_id": run_id}, replace=True)


def read_active_pointer(backend: LocalBackend, source_file_id: str) -> dict | None:
    """원본별 포인터와 대상 manifest를 확인한다. 포인터가 없으면 None을 반환한다."""
    value = _read_json(_active_path(backend, source_file_id))
    if value is None:
        return None
    _check_fields(value, {"source_file_id", "run_id"})
    if value["source_file_id"] != source_file_id:
        raise ManifestError("요청과 활성 포인터의 source_file_id가 일치하지 않습니다")
    _require_target(backend, source_file_id, value["run_id"])
    return value


def list_active_pointers(backend: LocalBackend) -> list[dict]:
    """각 포인터와 참조를 검증한다. 여러 원본에 걸친 원자 스냅샷은 호출자 책임이다."""
    directory = backend._data_path(_active_root(backend))
    try:
        directory.lstat()
    except FileNotFoundError:
        return []
    pointers = []
    for path in sorted(directory.iterdir()):
        # 작성 중이거나 강제 종료로 남은 내부 임시 파일은 공개 포인터가 아니다.
        if _ACTIVE_TEMP.fullmatch(path.name):
            continue
        if path.suffix != ".json":
            raise ManifestError(f"활성 포인터 경로 이름이 올바르지 않습니다: {path.name}")
        value = read_active_pointer(backend, path.stem)
        if value is None:
            raise ManifestError(f"열거한 활성 포인터가 사라졌습니다: {path.name}")
        pointers.append(value)
    return pointers
