"""LocalBackend: 로컬 파일시스템 lake 구현 (기획서 8.5).

규칙
- raw: 수집기만 새 파일을 추가한다. _incoming 임시 파일 → 크기·해시 확인 → 새 이름으로 link.
  같은 이름이 있으면 RawExistsError (덮어쓰기 거부, link는 원자적으로 실패한다).
- data 쓰기: 생성 시 고정한 정책으로 staging·publish·cleanup을 검사한다.
  등록된 데이터셋 읽기는 쓰기 정책과 독립적이다.
- data 게시: _staging/<run_id>/ 에 쓰고 → 검사(일반 파일만, 심볼릭 링크 거부) → 버전 디렉터리
  v=<run_id> 로 rename → 포인터 파일 _manifests/<dataset>/<partition>.json 을 임시 파일 작성 후
  os.replace 로 교체.
- 작성자 잠금: publish·cleanup 은 같은 파티션의 PartitionLock 을 잡은 상태에서만 호출할 수 있다
  (lock 인자로 강제). 그래서 정리 작업이 도는 동안 포인터는 바뀌지 않는다.
- 버전 이름은 다시 쓰지 않는다. 정리로 지운 버전은 tombstone 으로 남겨 같은 이름의 재게시를 거부한다.
- 작성자 잠금 유효성: 잠금 객체의 assert_held() 로 서버에서 실제로 잠금을 보유 중인지 확인한다.
  publish 는 시작과 포인터 교체 직전에, cleanup 은 시작과 버전 삭제 직전마다 확인한다.
  잠금 연결이 닫혔거나 잠금을 잃었으면 LockLostError 로 작업을 중단한다.
- 독자: reading()/pin_read() 로 버전을 고정(pin)한 뒤 그 버전의 파일 목록만 읽는다. 독자는 잠금을 잡지 않는다.
  pin 은 읽기 획득마다 고유 토큰 파일(_readers/<run>/<dataset>/<partition>/<version>/<token>)이라
  동시 등록이 서로를 덮어쓰지 않고, 한 읽기가 끝나도 같은 버전을 읽는 다른 읽기의 보호는 남는다.
  finish_run(run) 은 그 run 의 모든 읽기가 끝난 뒤에만 호출한다.
  pin 을 만든 뒤 포인터를 다시 확인해, 그사이 포인터가 바뀌었으면 pin 을 지우고 다시 시도한다.
  정리 보호 근거: 정리는 잠금 아래에서 포인터 P를 읽은 뒤 pin 목록을 읽는다. 포인터는 같은 버전으로
  돌아오지 않으므로, "pin 생성 → 포인터 재확인"에 성공한 독자의 버전은 정리 시점에 현재 버전(P)이었거나
  그 pin 이 정리 작업에 이미 보였다. 둘 다 삭제 대상이 아니다.
- 경로: 이름은 허용 문자만 쓴다. 데이터 경로는 허용 루트 안의 각 구성 요소를 lstat 으로
  검사해 심볼릭 링크 별칭을 거부한다. staging 안의 특수 파일도 거부한다.
GCS 백엔드는 7단계에서 같은 계약으로 따로 구현·시험한다.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
import shutil
import stat
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Callable, Iterator

from .lock import lock_key
from .policy import DatasetPolicy, validate_dataset_name

_HEX_SHA = re.compile(r"[0-9a-f]{64}")
_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.=-]*$")


BRONZE_SPLIT_LOCK = ("bronze_split", "global")
_BRONZE_DATASETS = frozenset({"bronze_real", "quarantine_bronze_split"})


class RawExistsError(FileExistsError):
    pass


class PathEscapeError(ValueError):
    pass


class ManifestError(RuntimeError):
    pass


class LockRequiredError(RuntimeError):
    pass


class LockLostError(LockRequiredError):
    pass


def _open_nofollow(path: Path):
    stream = os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb")
    try:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise PathEscapeError(f"일반 파일이 아님: {path}")
    except BaseException:
        stream.close()
        raise
    return stream


def _read_metadata(path: Path):
    """메타데이터 누락과 손상을 구분하고 일반 파일만 연다."""
    def unique_fields(pairs):
        fields = dict(pairs)
        if len(fields) != len(pairs):
            raise ManifestError("메타데이터 키가 중복됨")
        return fields

    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise ManifestError("일반 메타데이터 파일이 아님")
        try:
            value = json.load(stream, object_pairs_hook=unique_fields)
        except ValueError as error:
            raise ManifestError("메타데이터 JSON 형식 오류") from error
    if type(value) is not dict:
        raise ManifestError("메타데이터는 JSON 객체여야 함")
    return value


def _validate_file_entries(entries: list[dict]) -> None:
    if type(entries) is not list or not entries:
        raise ManifestError("메타데이터에 파일 목록이 필요함")
    paths = set()
    for entry in entries:
        if type(entry) is not dict or entry.keys() != {"path", "bytes", "sha256"}:
            raise ManifestError("파일 메타데이터 필드가 잘못됨")
        name = entry["path"]
        if type(name) is not str or not name or "\0" in name:
            raise ManifestError("파일 경로 형식이 잘못됨")
        path = PurePosixPath(name)
        if (not path.parts or path.is_absolute() or ".." in path.parts
                or path.as_posix() != name or path in paths):
            raise ManifestError(f"정규 상대 경로가 아니거나 중복됨: {name!r}")
        if (type(entry["bytes"]) is not int or entry["bytes"] < 0
                or type(entry["sha256"]) is not str or not _HEX_SHA.fullmatch(entry["sha256"])):
            raise ManifestError("파일 크기 또는 해시 형식이 잘못됨")
        paths.add(path)
    if any(parent in paths for path in paths for parent in path.parents):
        raise ManifestError("파일 경로가 다른 파일의 상위 경로로 쓰임")


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with _open_nofollow(path) as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _check_name(*parts: str) -> None:
    for p in parts:
        if not isinstance(p, str) or not _NAME.fullmatch(p) or p in (".", ".."):
            raise PathEscapeError(f"허용되지 않는 이름: {p!r}")


@dataclass(frozen=True)
class Manifest:
    dataset: str
    partition: str
    version: str
    files: list[dict]
    published_at: float
    source_file_id: str | None = None
    row_count: int | None = None


class LocalBackend:
    # 인스턴스의 다른 속성을 유지하면서 정책 저장 슬롯은 한 번만 설정한다.
    __slots__ = ("_policy", "__dict__", "__weakref__")

    PIN_RETRIES = 50

    def __init__(self, root: str | os.PathLike, *, policy: DatasetPolicy):
        if type(policy) is not DatasetPolicy:
            raise TypeError("policy는 정확히 DatasetPolicy 타입이어야 합니다")
        self._policy = policy
        self.root = Path(root).resolve()
        self.raw = self.root / "raw"
        self.data = self.root / "data"

    @property
    def policy(self) -> DatasetPolicy:
        """생성 시 고정한 데이터셋 쓰기 정책."""
        return self._policy

    def __setattr__(self, name: str, value: object) -> None:
        if name == "_policy" and hasattr(self, "_policy"):
            raise AttributeError("생성된 backend의 policy는 교체할 수 없습니다")
        super().__setattr__(name, value)

    def __delattr__(self, name: str) -> None:
        if name == "_policy":
            raise AttributeError("생성된 backend의 policy는 삭제할 수 없습니다")
        super().__delattr__(name)

    # ---- 경로 안전 ----
    def _inside(self, path: Path, base: Path) -> Path:
        p = Path(os.path.realpath(path))
        b = Path(os.path.realpath(base))
        if p != b and b not in p.parents:
            raise PathEscapeError(f"{p} 는 {b} 밖의 경로")
        return p

    def _data_path(self, path: Path) -> Path:
        """정책으로 검사한 데이터 이름이 가리키는 경로를 별칭 없이 사용한다."""
        if not path.is_relative_to(self.data) or not path.is_relative_to(self.root):
            raise PathEscapeError(f"데이터 루트 밖의 경로: {path}")
        parts = path.relative_to(self.root).parts
        if ".." in parts:
            raise PathEscapeError(f"상위 경로를 포함한 데이터 경로: {path}")
        # 루트 안의 링크도 다른 데이터셋을 가리킬 수 있다. 누락만 허용하고
        # 권한 오류는 그대로 전파한다. 아직 없는 구성 요소 뒤에는 검사할 항목이 없다.
        current = self.root
        for part in ("", *parts):
            current = current / part
            try:
                mode = current.lstat().st_mode
            except FileNotFoundError:
                break
            if stat.S_ISLNK(mode):
                raise PathEscapeError(f"데이터 경로의 심볼릭 링크 거부: {current}")
        return path

    @staticmethod
    def _require_lock(lock, dataset: str, partition: str) -> None:
        if (lock is None or getattr(lock, "held", False) is not True
                or getattr(lock, "key", None) != lock_key(dataset, partition)
                or not callable(getattr(lock, "assert_held", None))):
            raise LockRequiredError(f"{dataset}/{partition} 의 PartitionLock 을 잡은 상태에서만 호출할 수 있음")
        lock.assert_held()  # 서버에서 실제 보유 확인. 잃었으면 LockLostError

    # ---- raw (수집기 전용) ----
    def ingest_raw(self, src: str | os.PathLike, name: str, expected_sha256: str | None = None) -> Path:
        _check_name(name)
        incoming = self.raw / "_incoming"
        incoming.mkdir(parents=True, exist_ok=True)
        final = self._inside(self.raw / name, self.raw)
        if final.exists():
            raise RawExistsError(f"raw 파일이 이미 있음: {name}")
        tmp = incoming / f".{name}.{uuid.uuid4().hex}.part"
        shutil.copyfile(src, tmp)
        with open(tmp, "rb") as f:
            os.fsync(f.fileno())
        if os.path.getsize(tmp) != os.path.getsize(src):
            tmp.unlink()
            raise IOError("크기 불일치")
        digest = _sha256(tmp)
        if expected_sha256 and digest != expected_sha256:
            tmp.unlink()
            raise IOError("해시 불일치")
        try:
            os.link(tmp, final)  # 이미 있으면 FileExistsError: 원자적 덮어쓰기 거부
        except FileExistsError as e:
            raise RawExistsError(f"raw 파일이 이미 있음: {name}") from e
        finally:
            tmp.unlink(missing_ok=True)
        _fsync_dir(self.raw)
        return final

    # ---- data: staging → 버전 디렉터리 → 포인터 ----
    def staging_dir(self, dataset: str, partition: str, run_id: str, *,
                    exclusive: bool = False) -> Path:
        _check_name(dataset, partition, run_id)
        self.policy.validate_write("staging", dataset)
        d = self._data_path(self.data / "_staging" / run_id / dataset / partition)
        if type(exclusive) is not bool:
            raise ValueError("exclusive는 bool이어야 합니다")
        # 독점 생성은 실제 leaf mkdir에서 기존 빈 디렉터리도 원자적으로 거부한다.
        d.mkdir(parents=True, exist_ok=not exclusive)
        return d

    def _version_dir(self, dataset: str, partition: str, version: str) -> Path:
        return self._data_path(self.data / dataset / partition / f"v={version}")

    def _pointer(self, dataset: str, partition: str) -> Path:
        return self._data_path(self.data / "_manifests" / dataset / f"{partition}.json")

    def _tombstone(self, dataset: str, partition: str, version: str) -> Path:
        return self._data_path(self.data / "_manifests" / "_tombstones" / dataset / partition / version)

    @staticmethod
    def _scan_staging(stage: Path) -> list[Path]:
        """staging 안의 모든 항목을 lstat 으로 검사: 심볼릭 링크·특수 파일 거부, 일반 파일 목록 반환."""
        def fail_scan(error: OSError) -> None:
            # 탐색하지 못한 디렉터리를 누락해 부분 측정·부분 게시하지 않는다.
            raise error

        files: list[Path] = []
        for root, dirs, names in os.walk(stage, followlinks=False, onerror=fail_scan):
            for n in dirs:
                if stat.S_ISLNK(os.lstat(Path(root) / n).st_mode):
                    raise PathEscapeError(f"staging 안의 심볼릭 링크 거부: {Path(root) / n}")
            for n in names:
                p = Path(root) / n
                mode = os.lstat(p).st_mode
                if stat.S_ISLNK(mode):
                    raise PathEscapeError(f"staging 안의 심볼릭 링크 거부: {p}")
                if not stat.S_ISREG(mode):
                    raise PathEscapeError(f"일반 파일이 아님: {p}")
                files.append(p)
        return sorted(files)

    def publish(self, dataset: str, partition: str, run_id: str, *, lock,
                _hooks: dict[str, Callable[[], None]] | None = None) -> Manifest:
        """일반 데이터셋의 staging을 버전과 원자 포인터로 게시한다."""
        self.policy.validate_write("publish", dataset)
        if dataset in _BRONZE_DATASETS:
            raise LockRequiredError("bronze 게시에는 publish_bronze_run이 필요함")
        return self._publish(dataset, partition, run_id, lock=lock, _hooks=_hooks)

    def _publish(self, dataset: str, partition: str, run_id: str, *, lock,
                 _hooks: dict[str, Callable[[], None]] | None = None,
                 global_lock=None, source_file_id: str | None = None,
                 row_count: int | None = None) -> Manifest:
        self.policy.validate_write("publish", dataset)
        bronze = dataset in _BRONZE_DATASETS
        if bronze:
            self._require_lock(global_lock, *BRONZE_SPLIT_LOCK)
            if source_file_id is None or row_count is None:
                raise ManifestError("bronze 게시에는 원본 식별자와 행 수가 필요함")
        self._require_lock(lock, dataset, partition)
        hooks = _hooks or {}
        _check_name(dataset, partition, run_id)
        # 포인터·버전의 별칭을 staging 생성이나 버전 이동 전에 확인한다.
        ptr = self._pointer(dataset, partition)
        vdir = self._version_dir(dataset, partition, run_id)
        tombstone = self._tombstone(dataset, partition, run_id)
        stage = self.staging_dir(dataset, partition, run_id)
        files = self._scan_staging(stage)
        if not files:
            raise ManifestError("staging이 비어 있음")
        if vdir.exists() or tombstone.exists():
            raise ManifestError(f"이미 쓰였던 버전 이름: {run_id}")
        vdir.parent.mkdir(parents=True, exist_ok=True)
        entries = []
        for p in files:
            with _open_nofollow(p) as f:
                os.fsync(f.fileno())
            entries.append({"path": str(p.relative_to(stage)), "bytes": os.lstat(p).st_size, "sha256": _sha256(p)})
        if bronze:
            self._require_lock(global_lock, *BRONZE_SPLIT_LOCK)
            self._require_lock(lock, dataset, partition)
        os.rename(stage, vdir)
        _fsync_dir(vdir.parent)
        m = {"dataset": dataset, "partition": partition, "version": run_id,
             "files": entries, "published_at": time.time()}
        if bronze:
            m.update(source_file_id=source_file_id, row_count=row_count)
        ptr.parent.mkdir(parents=True, exist_ok=True)
        tmp = ptr.with_name(f".{ptr.name}.{uuid.uuid4().hex}.tmp")
        try:
            with tmp.open("x", encoding="utf-8") as f:
                json.dump(m, f)
                f.flush()
                os.fsync(f.fileno())
            if "before_pointer_replace" in hooks:  # 시험용: 버전 이동 직후
                hooks["before_pointer_replace"]()
            if bronze:
                self._require_lock(global_lock, *BRONZE_SPLIT_LOCK)
            self._require_lock(lock, dataset, partition)
            os.replace(tmp, ptr)
            _fsync_dir(ptr.parent)
        except BaseException as error:
            try:
                tmp.unlink(missing_ok=True)
            except OSError as cleanup_error:
                error.add_note(f"임시 파티션 포인터 정리 실패: {cleanup_error!r}")
            raise
        return Manifest(**m)

    def manifest(self, dataset: str, partition: str) -> Manifest | None:
        _check_name(dataset, partition)
        validate_dataset_name(dataset)
        ptr = self._pointer(dataset, partition)
        raw = _read_metadata(ptr)
        if raw is None:
            return None
        try:
            manifest = Manifest(**raw)
        except TypeError as error:
            raise ManifestError("파티션 포인터 필드가 잘못됨") from error
        _check_name(manifest.dataset, manifest.partition, manifest.version)
        validate_dataset_name(manifest.dataset)
        if (manifest.dataset, manifest.partition) != (dataset, partition):
            raise ManifestError("manifest의 데이터셋·파티션이 요청과 일치하지 않음")
        if type(manifest.published_at) not in (int, float) or not math.isfinite(manifest.published_at):
            raise ManifestError("파티션 게시 시각이 잘못됨")
        _validate_file_entries(manifest.files)
        if dataset in _BRONZE_DATASETS:
            source, rows = manifest.source_file_id, manifest.row_count
            # v14 전 일반 포인터는 출처 필드가 없는 기존 형식으로 읽는다.
            if "source_file_id" in raw or "row_count" in raw:
                if (type(source) is not str or not _HEX_SHA.fullmatch(source)
                        or type(rows) is not int or rows < 1
                        or (dataset == "quarantine_bronze_split" and partition != f"source_file_id={source}")):
                    raise ManifestError("bronze 파티션 메타데이터가 잘못됨")
        return manifest

    def files_of(self, m: Manifest, verify: bool = True) -> list[Path]:
        _check_name(m.dataset, m.partition, m.version)
        validate_dataset_name(m.dataset)
        vdir = self._version_dir(m.dataset, m.partition, m.version)
        out = []
        for e in m.files:
            path = vdir / e["path"]
            if not path.is_relative_to(vdir):
                raise PathEscapeError(f"버전 디렉터리 밖의 파일: {path}")
            p = self._data_path(path)
            if verify and (p.lstat().st_size != e["bytes"] or _sha256(p) != e["sha256"]):
                raise ManifestError(f"해시 불일치: {p}")
            out.append(p)
        return out

    # ---- 독자: pin(읽기 등록) ----
    def _pin_path(self, run_id: str, dataset: str, partition: str, version: str, token: str) -> Path:
        _check_name(run_id, dataset, partition, version, token)
        validate_dataset_name(dataset)
        path = self.data / "_manifests" / "_readers" / run_id / dataset / partition / version / token
        return self._data_path(path)

    def unpin(self, run_id: str, m: Manifest, token: str) -> None:
        """이 읽기(token)의 pin 만 지운다. 같은 버전을 읽는 다른 읽기의 pin 은 남는다."""
        self._pin_path(run_id, m.dataset, m.partition, m.version, token).unlink(missing_ok=True)

    def _create_pin(self, run_id: str, m: Manifest) -> str:
        token = uuid.uuid4().hex
        pin = self._pin_path(run_id, m.dataset, m.partition, m.version, token)
        pin.parent.mkdir(parents=True, exist_ok=True)
        os.close(os.open(pin, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644))
        return token

    def pin_version(self, run_id: str, m: Manifest) -> str:
        """정확한 버전에 토큰을 만든다. 호출자는 활성 포인터를 재확인해야 한다."""
        _check_name(run_id, m.dataset, m.partition, m.version)
        validate_dataset_name(m.dataset)
        version = self._version_dir(m.dataset, m.partition, m.version)
        tombstone = self._tombstone(m.dataset, m.partition, m.version)
        if not version.is_dir() or tombstone.exists():
            raise FileNotFoundError("지정한 버전을 pin할 수 없음")
        token = self._create_pin(run_id, m)
        try:
            if not version.is_dir() or tombstone.exists():
                raise FileNotFoundError("pin 중 지정한 버전이 정리됨")
        except BaseException as error:
            try:
                self.unpin(run_id, m, token)
            except OSError as cleanup_error:
                error.add_note(f"pin 정리 실패: {cleanup_error!r}")
            raise
        return token

    def pin_read(self, run_id: str, dataset: str, partition: str, *,
                 _between_read_and_pin: Callable[[], None] | None = None) -> tuple[Manifest, str]:
        """현재 게시본을 이 읽기의 고유 토큰으로 pin 하고 (Manifest, token) 을 돌려준다."""
        _check_name(run_id)
        validate_dataset_name(dataset)
        if dataset in _BRONZE_DATASETS:
            raise ManifestError("bronze 읽기에는 reading_bronze_snapshot이 필요함")
        for _ in range(self.PIN_RETRIES):
            m = self.manifest(dataset, partition)
            if m is None:
                raise ManifestError("게시본 없음")
            if _between_read_and_pin:
                _between_read_and_pin()
            token = self._create_pin(run_id, m)
            try:
                now = self.manifest(dataset, partition)
                if now is not None and now.version == m.version:
                    return m, token
            except BaseException as error:
                try:
                    self.unpin(run_id, m, token)
                except OSError as cleanup_error:
                    error.add_note(f"pin 정리 실패: {cleanup_error!r}")
                raise
            self.unpin(run_id, m, token)
        raise ManifestError("포인터가 계속 바뀌어 pin 실패")

    @contextmanager
    def reading(self, run_id: str, dataset: str, partition: str,
                verify: bool = True) -> Iterator[tuple[Manifest, list[Path]]]:
        """with lk.reading(run, ds, part) as (m, files): ...  — 블록 동안 그 버전은 정리되지 않는다.
        같은 run 안에서 중첩·병렬로 써도 각 읽기가 자기 pin 을 따로 가진다."""
        m, token = self.pin_read(run_id, dataset, partition)
        try:
            yield m, self.files_of(m, verify=verify)
        finally:
            self.unpin(run_id, m, token)

    def finish_run(self, run_id: str) -> None:
        """run 의 남은 pin 을 모두 지운다. 그 run 의 모든 읽기가 끝난 뒤에만 호출한다."""
        _check_name(run_id)
        run = self._data_path(self.data / "_manifests" / "_readers" / run_id)
        shutil.rmtree(run, ignore_errors=True)

    def _pinned_versions(self, dataset: str, partition: str) -> set[str]:
        base = self._data_path(self.data / "_manifests" / "_readers")
        try:
            base.lstat()
        except FileNotFoundError:
            return set()
        def fail_pin_scan(error: OSError) -> None:
            # 종료된 독자의 메타데이터 제거만 허용한다. 접근 오류 등은 정리를 중단한다.
            if not isinstance(error, FileNotFoundError):
                raise error

        # glob은 접근 오류를 숨기므로 pin 트리를 직접 읽는다. 정상 unpin의 토큰
        # 제거는 staging 후보 손실과 달리 끝난 독자의 보호 해제이므로 건너뛴다.
        versions: set[str] = set()
        for root, dirs, names in os.walk(base, followlinks=False, onerror=fail_pin_scan):
            for name in dirs + names:
                path = Path(root) / name
                try:
                    mode = path.lstat().st_mode
                except FileNotFoundError:
                    continue
                if stat.S_ISLNK(mode):
                    raise PathEscapeError(f"pin 경로의 심볼릭 링크 거부: {path}")
                if name in dirs:
                    if not stat.S_ISDIR(mode):
                        raise PathEscapeError(f"pin 디렉터리의 종류가 바뀜: {path}")
                    continue
                if not stat.S_ISREG(mode):
                    raise PathEscapeError(f"일반 pin 파일이 아님: {path}")
                parts = path.relative_to(base).parts
                if len(parts) != 5:
                    raise ManifestError("pin 경로 형식이 올바르지 않음")
                _check_name(*parts)
                _, pin_dataset, pin_partition, version, _ = parts
                validate_dataset_name(pin_dataset)
                self._data_path(path)
                if (pin_dataset, pin_partition) == (dataset, partition):
                    versions.add(version)
        return versions

    # ---- 정리 ----
    def cleanup(self, dataset: str, partition: str, *, lock, retention_s: float = 7 * 86400,
                now: float | None = None) -> list[str]:
        """현재 버전, 활성 bronze 참조, 보존 기간 안의 직전 버전과 pin을 보호한다.
        지운 버전은 tombstone을 먼저 남겨 같은 이름의 재게시를 막는다."""
        self.policy.validate_write("cleanup", dataset)
        self._require_lock(lock, dataset, partition)
        _check_name(dataset, partition)
        now = time.time() if now is None else now
        base = self._data_path(self.data / dataset / partition)
        m = self.manifest(dataset, partition)            # 잠금 아래이므로 정리 동안 포인터 불변
        keep = set()
        if dataset in _BRONZE_DATASETS:
            from .bronze_runs import _active_versions

            keep.update(_active_versions(self, dataset, partition))
        # 독자의 포인터 재확인과 짝을 이루도록 모든 포인터 뒤에 pin을 읽는다.
        keep.update(self._pinned_versions(dataset, partition))
        if m:
            keep.add(m.version)
        try:
            entries = list(base.iterdir())
        except FileNotFoundError:
            return []
        versions = sorted((p for p in entries if p.is_dir() and not p.is_symlink() and p.name.startswith("v=")),
                          key=lambda p: p.stat().st_mtime, reverse=True)
        older = [v for v in versions if m is None or v.name != f"v={m.version}"]
        if older and now - older[0].stat().st_mtime <= retention_s:
            keep.add(older[0].name[2:])  # 보존 기간 안의 직전 버전
        removed = []
        for v in versions:
            ver = v.name[2:]
            if ver in keep:
                continue
            self._require_lock(lock, dataset, partition)  # 삭제 직전 잠금 재확인
            version = self._data_path(v)
            tomb = self._tombstone(dataset, partition, ver)
            tomb.parent.mkdir(parents=True, exist_ok=True)
            tomb.touch()
            shutil.rmtree(version)
            removed.append(ver)
        return removed

    def list_versions(self, dataset: str, partition: str) -> list[str]:
        _check_name(dataset, partition)
        validate_dataset_name(dataset)
        base = self._data_path(self.data / dataset / partition)
        if not base.exists():
            return []
        return sorted(self._data_path(p).name[2:] for p in base.iterdir() if p.name.startswith("v="))
