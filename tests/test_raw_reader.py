"""임시 raw 파일로 읽기와 F-02 변경 확인 계약을 검증한다."""
import errno
import hashlib
import os
from pathlib import Path

import pytest

from lake_io import DatasetPolicy
from lake_io.local import LocalBackend, PathEscapeError


NAME = "fixture.csv.gz"
PAYLOAD = b"raw-container-fixture\x00\xff" * (1 << 16)
DIGEST = hashlib.sha256(PAYLOAD).hexdigest()


@pytest.fixture
def raw_file(tmp_path):
    backend = LocalBackend(tmp_path / "storage", policy=DatasetPolicy("real"))
    backend.raw.mkdir(parents=True)
    path = backend.raw / NAME
    path.write_bytes(PAYLOAD)
    return backend, path


def assert_fd_closed(fd):
    with pytest.raises(OSError) as caught:
        os.fstat(fd)
    assert caught.value.errno == errno.EBADF


def test_reads_verified_bytes_from_start_and_closes_fd(raw_file):
    from lake_io.raw_reader import open_raw_container

    backend, path = raw_file
    with open_raw_container(backend, NAME, DIGEST) as source:
        fd = source.fileno()
        assert source.tell() == 0
        assert source.read() == PAYLOAD
        assert source.seek(0) == 0
        assert not source.writable()
        assert os.path.samestat(os.fstat(fd), path.stat())
    assert source.closed
    assert_fd_closed(fd)
    assert not backend.data.exists()


def test_wrong_digest_fails_before_yield_and_closes_fd(raw_file, monkeypatch):
    from lake_io.raw_reader import RawIntegrityError, open_raw_container

    backend, _ = raw_file
    opened = []
    original_open = os.open

    def track_open(path, flags, *args, **kwargs):
        fd = original_open(path, flags, *args, **kwargs)
        opened.append(fd)
        return fd

    monkeypatch.setattr(os, "open", track_open)
    with pytest.raises(RawIntegrityError, match="SHA-256"):
        with open_raw_container(backend, NAME, "0" * 64):
            pytest.fail("해시가 잘못된 원본을 제공했다")
    assert opened
    for fd in opened:
        assert_fd_closed(fd)


@pytest.mark.parametrize("digest", [None, True, b"0" * 64, "A" * 64, "g" * 64, "0" * 63, "0" * 64 + "\n"])
def test_invalid_expected_digest_is_rejected_before_open(digest, raw_file, monkeypatch):
    from lake_io.raw_reader import open_raw_container

    backend, _ = raw_file

    def unexpected_open(*args, **kwargs):
        pytest.fail("잘못된 해시로 파일시스템 열기를 시도했다")

    monkeypatch.setattr(os, "open", unexpected_open)
    with pytest.raises(ValueError, match="expected_sha256"):
        with open_raw_container(backend, NAME, digest):
            pytest.fail("잘못된 해시 형식을 허용했다")


@pytest.mark.parametrize(
    "name",
    [
        None, True, Path(NAME), "", ".", "..", "../fixture.csv.gz", "sub/file",
        "/fixture.csv.gz", r"sub\file", NAME + "\n",
    ],
)
def test_rejects_non_flat_name(name, raw_file):
    from lake_io.raw_reader import open_raw_container

    backend, _ = raw_file
    with pytest.raises(PathEscapeError):
        with open_raw_container(backend, name, DIGEST):
            pytest.fail("평평하지 않은 이름으로 원본을 열었다")


@pytest.mark.parametrize("target_inside", [True, False])
def test_file_symlink_is_rejected(raw_file, tmp_path, target_inside):
    from lake_io.raw_reader import open_raw_container

    backend, path = raw_file
    target = (backend.raw if target_inside else tmp_path) / "target.gz"
    path.rename(target)
    path.symlink_to(target)
    with pytest.raises((PathEscapeError, OSError)):
        with open_raw_container(backend, NAME, DIGEST):
            pytest.fail("원본 심볼릭 링크를 따라갔다")


@pytest.mark.parametrize("directory", ["root", "raw"])
def test_symlinked_directory_is_rejected(raw_file, tmp_path, directory):
    from lake_io.raw_reader import open_raw_container

    backend, _ = raw_file
    original = getattr(backend, directory)
    target = tmp_path / "moved"
    original.rename(target)
    original.symlink_to(target, target_is_directory=True)
    with pytest.raises((PathEscapeError, OSError)):
        with open_raw_container(backend, NAME, DIGEST):
            pytest.fail("디렉터리 심볼릭 링크를 따라갔다")


@pytest.mark.parametrize("kind", ["directory", "fifo"])
def test_non_regular_file_is_rejected(raw_file, kind):
    from lake_io.raw_reader import open_raw_container

    backend, path = raw_file
    path.unlink()
    if kind == "directory":
        path.mkdir()
    else:
        os.mkfifo(path)
    with pytest.raises((PathEscapeError, OSError)):
        with open_raw_container(backend, NAME, DIGEST):
            pytest.fail("일반 파일이 아닌 원본을 제공했다")


def test_final_open_does_not_follow_symlink_swapped_after_check(raw_file, monkeypatch):
    from lake_io.raw_reader import open_raw_container

    backend, path = raw_file
    target = path.with_name("other.gz")
    original_open = os.open

    def swap_before_open(name, flags, *args, **kwargs):
        if Path(name).name == NAME:
            path.rename(target)
            path.symlink_to(target)
        return original_open(name, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", swap_before_open)
    with pytest.raises(OSError) as caught:
        with open_raw_container(backend, NAME, DIGEST):
            pytest.fail("열기 직전에 바뀐 심볼릭 링크를 따라갔다")
    assert path.is_symlink()
    assert caught.value.errno == errno.ELOOP


def test_detects_in_place_change_on_same_fd_and_closes_it(raw_file):
    from lake_io.raw_reader import RawIntegrityError, open_raw_container

    backend, path = raw_file
    with pytest.raises(RawIntegrityError, match="SHA-256"):
        with open_raw_container(backend, NAME, DIGEST) as source:
            fd = source.fileno()
            source.read(1)
            with path.open("r+b") as writer:
                writer.write(b"!")
    assert source.closed
    assert_fd_closed(fd)


@pytest.mark.parametrize("change", ["same-bytes", "remove", "replace-raw-dir"])
def test_detects_path_replacement_independently_of_content_hash(raw_file, change):
    from lake_io.raw_reader import RawIntegrityError, open_raw_container

    backend, path = raw_file
    with pytest.raises(RawIntegrityError, match="경로"):
        with open_raw_container(backend, NAME, DIGEST) as source:
            fd = source.fileno()
            if change == "same-bytes":
                replacement = path.with_name("replacement.gz")
                replacement.write_bytes(PAYLOAD)
                replacement.replace(path)
            elif change == "remove":
                path.unlink()
            else:
                backend.raw.rename(backend.root / "old_raw")
                backend.raw.mkdir()
                os.link(backend.root / "old_raw" / NAME, path)
            # 열린 파일의 바이트가 일치하더라도 현재 경로와 연결이 달라졌는지 확인한다.
            assert source.read(1) == PAYLOAD[:1]
    assert source.closed
    assert_fd_closed(fd)


def test_consumer_exception_is_preserved_even_if_file_also_changes(raw_file):
    from lake_io.raw_reader import open_raw_container

    backend, path = raw_file
    original = RuntimeError("소비자 실패")
    with pytest.raises(RuntimeError) as caught:
        with open_raw_container(backend, NAME, DIGEST) as source:
            fd = source.fileno()
            path.unlink()
            raise original
    assert caught.value is original
    assert source.closed
    assert_fd_closed(fd)
