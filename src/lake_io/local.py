"""LocalBackend: 로컬 파일시스템 lake 구현 (기획서 8.5).

규칙
- raw: 수집기만 새 파일을 추가한다. _incoming 임시 파일 → 크기·해시 확인 → 새 이름으로 link.
  같은 이름이 있으면 RawExistsError (덮어쓰기 거부, link는 원자적으로 실패한다).
- data: _staging/<run_id>/ 에 쓰고 → 버전 디렉터리 v=<run_id> 로 rename → 포인터 파일
  _manifests/<dataset>/<partition>.json 을 임시 파일 작성 후 os.replace 로 교체해 게시.
- 독자는 포인터의 파일 목록만 읽는다.
- 모든 경로는 정규화한 뒤 허용 루트 안에 있는지 확인한다(문자열 접두사 비교 금지).
GCS 백엔드는 7단계에서 같은 계약으로 따로 구현·시험한다.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.=-]*$")


class RawExistsError(FileExistsError):
    pass


class PathEscapeError(ValueError):
    pass


class ManifestError(RuntimeError):
    pass


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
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
        if not _NAME.match(p) or p in (".", ".."):
            raise PathEscapeError(f"허용되지 않는 이름: {p!r}")


@dataclass(frozen=True)
class Manifest:
    dataset: str
    partition: str
    version: str
    files: list[dict]
    published_at: float


class LocalBackend:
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

    def publish(self, dataset: str, partition: str, run_id: str, *, _pause_before_pointer: float = 0.0) -> Manifest:
        """검증된 staging을 버전 디렉터리로 옮기고 포인터를 원자적으로 교체한다.
        동시 작성 방지는 호출자가 PartitionLock으로 보장한다."""
        stage = self.staging_dir(dataset, partition, run_id)
        files = sorted(p for p in stage.rglob("*") if p.is_file())
        if not files:
            raise ManifestError("staging이 비어 있음")
        vdir = self._version_dir(dataset, partition, run_id)
        if vdir.exists():
            raise ManifestError(f"이미 있는 버전: {run_id}")
        vdir.parent.mkdir(parents=True, exist_ok=True)
        entries = []
        for p in files:
            with open(p, "rb") as f:
                os.fsync(f.fileno())
            entries.append({"path": str(p.relative_to(stage)), "bytes": p.stat().st_size, "sha256": _sha256(p)})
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
        if _pause_before_pointer:
            time.sleep(_pause_before_pointer)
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

    def read_files(self, dataset: str, partition: str, verify: bool = True) -> tuple[Manifest, list[Path]]:
        m = self.manifest(dataset, partition)
        if m is None:
            raise ManifestError("게시본 없음")
        vdir = self._version_dir(dataset, partition, m.version)
        out = []
        for e in m.files:
            p = self._inside(vdir / e["path"], vdir)
            if verify and _sha256(p) != e["sha256"]:
                raise ManifestError(f"해시 불일치: {p}")
            out.append(p)
        return m, out

    # ---- 읽기 등록(정리 보호) ----
    def register_read(self, run_id: str, dataset: str, partition: str, version: str) -> None:
        _check_name(run_id, dataset, partition, version)
        d = self.data / "_manifests" / "_readers"
        d.mkdir(parents=True, exist_ok=True)
        p = d / f"{run_id}.json"
        cur = json.loads(p.read_text()) if p.exists() else []
        cur.append([dataset, partition, version])
        tmp = p.with_name(f".{p.name}.{uuid.uuid4().hex}.tmp")
        tmp.write_text(json.dumps(cur))
        os.replace(tmp, p)

    def finish_run(self, run_id: str) -> None:
        _check_name(run_id)
        (self.data / "_manifests" / "_readers" / f"{run_id}.json").unlink(missing_ok=True)

    def _protected(self, dataset: str, partition: str) -> set[str]:
        d = self.data / "_manifests" / "_readers"
        out: set[str] = set()
        if d.exists():
            for p in d.glob("*.json"):
                for ds, part, ver in json.loads(p.read_text()):
                    if ds == dataset and part == partition:
                        out.add(ver)
        return out

    # ---- 정리 ----
    def cleanup(self, dataset: str, partition: str, retention_s: float = 7 * 86400, now: float | None = None) -> list[str]:
        """현재 버전, 보존 기간 안의 직전 버전, 실행 중 run이 읽는 버전은 지우지 않는다.
        호출자는 publish와 같은 PartitionLock을 잡아야 한다."""
        _check_name(dataset, partition)
        now = time.time() if now is None else now
        base = self._inside(self.data / dataset / partition, self.data)
        if not base.exists():
            return []
        m = self.manifest(dataset, partition)
        keep = set(self._protected(dataset, partition))
        if m:
            keep.add(m.version)
        versions = sorted((p for p in base.iterdir() if p.is_dir() and p.name.startswith("v=")),
                          key=lambda p: p.stat().st_mtime, reverse=True)
        older = [v for v in versions if m is None or v.name != f"v={m.version}"]
        if older and now - older[0].stat().st_mtime <= retention_s:
            keep.add(older[0].name[2:])  # 보존 기간 안의 직전 버전
        removed = []
        for v in versions:
            ver = v.name[2:]
            if ver in keep:
                continue
            shutil.rmtree(self._inside(v, base))
            removed.append(ver)
        return removed

    def list_versions(self, dataset: str, partition: str) -> list[str]:
        base = self.data / dataset / partition
        return sorted(p.name[2:] for p in base.iterdir()) if base.exists() else []
