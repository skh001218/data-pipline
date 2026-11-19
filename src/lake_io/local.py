"""LocalBackend: 로컬 파일시스템 lake 구현 (기획서 8.5).

규칙
- raw: 수집기만 새 파일을 추가한다. _incoming 임시 파일 → 크기·해시 확인 → 새 이름으로 link.
  같은 이름이 있으면 RawExistsError (덮어쓰기 거부, link는 원자적으로 실패한다).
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
- 경로: 이름은 허용 문자만 쓰고, 데이터 경로는 realpath 로 정규화해 허용 루트 안인지 확인한다.
  staging 안의 파일·디렉터리는 lstat 으로 검사해 심볼릭 링크와 특수 파일을 거부한다.
GCS 백엔드는 7단계에서 같은 계약으로 따로 구현·시험한다.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import stat
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Iterator

from .lock import lock_key

_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.=-]*$")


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
    return os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb")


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
        if not isinstance(p, str) or not _NAME.match(p) or p in (".", ".."):
            raise PathEscapeError(f"허용되지 않는 이름: {p!r}")


@dataclass(frozen=True)
class Manifest:
    dataset: str
    partition: str
    version: str
    files: list[dict]
    published_at: float


class LocalBackend:
    PIN_RETRIES = 50

    def __init__(self, root: str | os.PathLike):
        self.root = Path(root).resolve()
        self.raw = self.root / "raw"
        self.data = self.root / "data"

    # ---- 경로 안전 ----
    def _inside(self, path: Path, base: Path) -> Path:
        p = Path(os.path.realpath(path))
        b = Path(os.path.realpath(base))
        if p != b and b not in p.parents:
            raise PathEscapeError(f"{p} 는 {b} 밖의 경로")
        return p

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
    def staging_dir(self, dataset: str, partition: str, run_id: str) -> Path:
        _check_name(dataset, partition, run_id)
        d = self._inside(self.data / "_staging" / run_id / dataset / partition, self.data)
        d.mkdir(parents=True, exist_ok=True)
        return d

    def _version_dir(self, dataset: str, partition: str, version: str) -> Path:
        return self._inside(self.data / dataset / partition / f"v={version}", self.data)

    def _pointer(self, dataset: str, partition: str) -> Path:
        return self._inside(self.data / "_manifests" / dataset / f"{partition}.json", self.data)

    def _tombstone(self, dataset: str, partition: str, version: str) -> Path:
        return self.data / "_manifests" / "_tombstones" / dataset / partition / version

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
        """검증된 staging을 버전 디렉터리로 옮기고 포인터를 원자적으로 교체한다."""
        self._require_lock(lock, dataset, partition)
        hooks = _hooks or {}
        stage = self.staging_dir(dataset, partition, run_id)
        files = self._scan_staging(stage)
        if not files:
            raise ManifestError("staging이 비어 있음")
        vdir = self._version_dir(dataset, partition, run_id)
        if vdir.exists() or self._tombstone(dataset, partition, run_id).exists():
            raise ManifestError(f"이미 쓰였던 버전 이름: {run_id}")
        vdir.parent.mkdir(parents=True, exist_ok=True)
        entries = []
        for p in files:
            with _open_nofollow(p) as f:
                os.fsync(f.fileno())
            entries.append({"path": str(p.relative_to(stage)), "bytes": os.lstat(p).st_size, "sha256": _sha256(p)})
        os.rename(stage, vdir)
        _fsync_dir(vdir.parent)
        m = {"dataset": dataset, "partition": partition, "version": run_id,
             "files": entries, "published_at": time.time()}
        ptr = self._pointer(dataset, partition)
        ptr.parent.mkdir(parents=True, exist_ok=True)
        tmp = ptr.with_name(f".{ptr.name}.{uuid.uuid4().hex}.tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(m, f)
            f.flush()
            os.fsync(f.fileno())
        if "before_pointer_replace" in hooks:  # 시험용: 버전 이동·임시 포인터 작성 완료 지점
            hooks["before_pointer_replace"]()
        try:
            self._require_lock(lock, dataset, partition)  # 포인터 교체 직전 재확인
        except Exception:
            tmp.unlink(missing_ok=True)
            raise
        os.replace(tmp, ptr)
        _fsync_dir(ptr.parent)
        return Manifest(**m)

    def manifest(self, dataset: str, partition: str) -> Manifest | None:
        ptr = self._pointer(dataset, partition)
        try:
            with open(ptr, encoding="utf-8") as f:
                return Manifest(**json.load(f))
        except FileNotFoundError:
            return None

    def files_of(self, m: Manifest, verify: bool = True) -> list[Path]:
        vdir = self._version_dir(m.dataset, m.partition, m.version)
        out = []
        for e in m.files:
            p = self._inside(vdir / e["path"], vdir)
            if verify and _sha256(p) != e["sha256"]:
                raise ManifestError(f"해시 불일치: {p}")
            out.append(p)
        return out

    # ---- 독자: pin(읽기 등록) ----
    def _pin_path(self, run_id: str, dataset: str, partition: str, version: str, token: str) -> Path:
        _check_name(run_id, dataset, partition, version, token)
        return self.data / "_manifests" / "_readers" / run_id / dataset / partition / version / token

    def unpin(self, run_id: str, m: Manifest, token: str) -> None:
        """이 읽기(token)의 pin 만 지운다. 같은 버전을 읽는 다른 읽기의 pin 은 남는다."""
        self._pin_path(run_id, m.dataset, m.partition, m.version, token).unlink(missing_ok=True)

    def pin_read(self, run_id: str, dataset: str, partition: str, *,
                 _between_read_and_pin: Callable[[], None] | None = None) -> tuple[Manifest, str]:
        """현재 게시본을 이 읽기의 고유 토큰으로 pin 하고 (Manifest, token) 을 돌려준다."""
        for _ in range(self.PIN_RETRIES):
            m = self.manifest(dataset, partition)
            if m is None:
                raise ManifestError("게시본 없음")
            if _between_read_and_pin:
                _between_read_and_pin()
            token = uuid.uuid4().hex
            pin = self._pin_path(run_id, dataset, partition, m.version, token)
            pin.parent.mkdir(parents=True, exist_ok=True)
            os.close(os.open(pin, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644))
            now = self.manifest(dataset, partition)
            if now is not None and now.version == m.version:
                return m, token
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
        shutil.rmtree(self.data / "_manifests" / "_readers" / run_id, ignore_errors=True)

    def _pinned_versions(self, dataset: str, partition: str) -> set[str]:
        base = self.data / "_manifests" / "_readers"
        if not base.exists():
            return set()
        return {p.parent.name for p in base.glob(f"*/{dataset}/{partition}/*/*")}

    # ---- 정리 ----
    def cleanup(self, dataset: str, partition: str, *, lock, retention_s: float = 7 * 86400,
                now: float | None = None) -> list[str]:
        """현재 버전, 보존 기간 안의 직전 버전, pin 된 버전은 지우지 않는다.
        지운 버전은 tombstone 을 먼저 남겨 같은 이름의 재게시를 막는다."""
        self._require_lock(lock, dataset, partition)
        _check_name(dataset, partition)
        now = time.time() if now is None else now
        base = self._inside(self.data / dataset / partition, self.data)
        if not base.exists():
            return []
        m = self.manifest(dataset, partition)            # 잠금 아래이므로 정리 동안 포인터 불변
        keep = self._pinned_versions(dataset, partition)  # 포인터를 읽은 뒤 pin 을 읽는다
        if m:
            keep.add(m.version)
        versions = sorted((p for p in base.iterdir() if p.is_dir() and not p.is_symlink() and p.name.startswith("v=")),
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
            tomb = self._tombstone(dataset, partition, ver)
            tomb.parent.mkdir(parents=True, exist_ok=True)
            tomb.touch()
            shutil.rmtree(self._inside(v, base))
            removed.append(ver)
        return removed

    def list_versions(self, dataset: str, partition: str) -> list[str]:
        base = self.data / dataset / partition
        return sorted(p.name[2:] for p in base.iterdir()) if base.exists() else []
