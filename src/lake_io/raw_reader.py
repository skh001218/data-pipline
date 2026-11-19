"""로컬 raw 컨테이너를 읽기 전용으로 열고 F-02 변경을 검사한다."""
from contextlib import ExitStack, contextmanager
import hashlib
import os
from pathlib import Path
import re
import stat
from typing import BinaryIO, Iterator

from .local import LocalBackend, PathEscapeError, _NAME


_SHA256 = re.compile(r"[0-9a-f]{64}")
_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_FILE_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
_CHUNK_SIZE = 1 << 20


class RawIntegrityError(OSError):
    """열린 raw 파일의 해시 또는 경로 연결을 확인할 수 없다."""


def _check_content(source: BinaryIO, expected_sha256: str) -> None:
    source.seek(0)
    digest = hashlib.sha256()
    for block in iter(lambda: source.read(_CHUNK_SIZE), b""):
        digest.update(block)
    if digest.hexdigest() != expected_sha256:
        raise RawIntegrityError("raw 컨테이너 SHA-256 불일치")


def _check_paths(bindings: tuple[tuple[Path, os.stat_result], ...]) -> None:
    # 파일과 그 상위 디렉터리 이름이 열었던 inode를 여전히 가리키는지 확인한다.
    for path, opened in bindings:
        try:
            current = path.lstat()
        except (FileNotFoundError, NotADirectoryError) as error:
            raise RawIntegrityError("raw 컨테이너 경로가 제거되거나 교체됨") from error
        if not os.path.samestat(current, opened):
            raise RawIntegrityError("raw 컨테이너 경로가 교체됨")


@contextmanager
def open_raw_container(
    backend: LocalBackend, name: str, expected_sha256: str
) -> Iterator[BinaryIO]:
    """기록된 소문자 SHA-256으로 검증한 raw 컨테이너를 읽기 전용으로 연다.

    `with open_raw_container(backend, name, expected_sha256) as source:` 안에서
    압축 리더에 source를 넘긴다. source는 처음에 오프셋 0에 있고 seek할 수
    있다. context가 소유한 스트림을 내부에서 닫지 않는다.

    진입과 정상 종료 시 같은 디스크립터의 전체 해시와 경로 연결을 검사한다.
    호출자 예외는 그대로 전파하고 종료 시 디스크립터를 닫는다. 이 검사는
    호스트의 파일 수정을 막거나 두 검사 사이의 스냅샷을 보장하지 않는다.
    """
    if type(expected_sha256) is not str or _SHA256.fullmatch(expected_sha256) is None:
        raise ValueError("expected_sha256은 소문자 SHA-256 hex 64자여야 합니다")
    # 기존 평평한 이름 문법을 전체 일치로 적용해 마지막 개행도 거부한다.
    if type(name) is not str or _NAME.fullmatch(name) is None:
        raise PathEscapeError("허용되지 않는 raw 컨테이너 이름")
    root, raw = backend.root, backend.raw
    if raw != root / "raw" or root.resolve() != root:
        raise PathEscapeError("허용되지 않는 raw 디렉터리 경로")

    with ExitStack() as stack:
        # 디렉터리를 고정하고 각 자식 이름을 부모 디스크립터 기준으로 연다.
        root_fd = os.open(root, _DIRECTORY_FLAGS)
        stack.callback(os.close, root_fd)
        raw_fd = os.open(raw.name, _DIRECTORY_FLAGS, dir_fd=root_fd)
        stack.callback(os.close, raw_fd)

        named = os.stat(name, dir_fd=raw_fd, follow_symlinks=False)
        if not stat.S_ISREG(named.st_mode):
            raise PathEscapeError("raw 컨테이너는 일반 파일이어야 합니다")
        # 종류 검사 뒤 FIFO로 바뀌더라도 열기가 대기하지 않게 한다.
        fd = os.open(name, _FILE_FLAGS, dir_fd=raw_fd)
        stack.callback(os.close, fd)
        opened = os.fstat(fd)
        if not stat.S_ISREG(opened.st_mode):
            raise PathEscapeError("열린 raw 컨테이너는 일반 파일이어야 합니다")
        if not os.path.samestat(named, opened):
            raise RawIntegrityError("열기 중 raw 컨테이너 경로가 교체됨")

        # 종료 해시가 소비자가 읽을 때 채운 버퍼를 재사용하지 않게 한다.
        source = stack.enter_context(os.fdopen(fd, "rb", buffering=0, closefd=False))
        bindings = ((root, os.fstat(root_fd)), (raw, os.fstat(raw_fd)), (raw / name, opened))
        _check_content(source, expected_sha256)
        _check_paths(bindings)
        source.seek(0)
        yield source
        _check_content(source, expected_sha256)
        _check_paths(bindings)
