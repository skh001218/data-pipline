"""일반 합성 파일에 대해 ledger의 fd I/O 경계를 검산한다."""

from hashlib import sha256
import os
from pathlib import Path
import stat

import pytest

from scripts import resource_calibration_ledger as ledger


@pytest.mark.parametrize("invalid", ["symlink", "write_mode", "noncanonical", "missing"])
def test_parent_validation_rejects_both_parent_pair_before_mutation(tmp_path, invalid):
    """두 번째 부모가 잘못되면 호출자에게 첫 번째 부모도 넘기지 않는다."""
    root_parent = tmp_path / "root-parent"
    root_parent.mkdir(mode=0o700)
    other = tmp_path / "other"
    other.mkdir(mode=0o700)
    config = str(other / "synthetic-config")
    if invalid == "symlink":
        alias = tmp_path / "alias"
        alias.symlink_to(other, target_is_directory=True)
        config = str(alias / "synthetic-config")
    elif invalid == "write_mode":
        other.chmod(0o770)
    elif invalid == "noncanonical":
        config = f"{other}//synthetic-config"
    else:
        config = str(other / "missing" / "synthetic-config")
    with pytest.raises((OSError, ValueError)):
        with ledger.open_parent_pair(str(root_parent / "synthetic-root"), config):
            pytest.fail("검사하지 않은 부모가 노출됐습니다")
    assert not list(root_parent.iterdir()) and not list(other.iterdir())


def test_held_parent_pair_pins_both_directories_across_name_replacement(tmp_path):
    """두 부모 이름이 바뀌어도 열린 fd로 처음에 연 위치에만 기록한다."""
    first, second, substitute = (tmp_path / name for name in ("first", "second", "substitute"))
    for directory in (first, second, substitute):
        directory.mkdir(mode=0o700)
    with ledger.open_parent_pair(str(first / "sample-a"), str(second / "sample-b")) as parents:
        first.rename(tmp_path / "first-held")
        second.rename(tmp_path / "second-held")
        first.symlink_to(substitute, target_is_directory=True)
        second.symlink_to(substitute, target_is_directory=True)
        for kind, value in (("root", b"alpha"), ("config", b"beta")):
            fd, name = parents[f"{kind}_parent_fd"], parents[f"{kind}_name"]
            result = ledger.install_verified_bytes(fd, name, value)
            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            assert result == {"sha256": sha256(value).hexdigest(), "dev": info.st_dev,
                              "ino": info.st_ino, "size": len(value)}
            assert stat.S_IMODE(info.st_mode) == 0o600
    assert not list(substitute.iterdir())
    assert (tmp_path / "first-held" / "sample-a").read_bytes() == b"alpha"
    assert (tmp_path / "second-held" / "sample-b").read_bytes() == b"beta"
    for key in ("root_parent_fd", "config_parent_fd"):
        with pytest.raises(OSError):
            os.fstat(parents[key])


def test_install_verifies_complete_bytes_on_same_fd_with_short_io(tmp_path, monkeypatch):
    """부분 쓰기와 부분 읽기를 하나의 O_RDWR fd에서 완료한다."""
    payload = b"synthetic-bytes"
    real_write, real_read, real_seek = os.write, os.read, os.lseek
    events = []

    def write(fd, data):
        """한 번에 일부 바이트만 쓴다."""
        events.append(("write", fd))
        return real_write(fd, data[:3])

    def read(fd, size):
        """한 번에 일부 바이트만 읽는다."""
        events.append(("read", fd))
        return real_read(fd, min(size, 2))

    def seek(fd, offset, whence):
        """동일 fd를 처음으로 되감는지 기록한다."""
        events.append(("seek", fd))
        return real_seek(fd, offset, whence)

    with ledger.open_parent_pair(str(tmp_path / "unused"), str(tmp_path / "sample")) as parents:
        with monkeypatch.context() as patch:
            patch.setattr(ledger.os, "write", write)
            patch.setattr(ledger.os, "read", read)
            patch.setattr(ledger.os, "lseek", seek)
            result = ledger.install_verified_bytes(parents["config_parent_fd"], "sample", payload)
    kinds = [kind for kind, _ in events]
    assert len({fd for _, fd in events}) == 1
    assert kinds.count("write") > 1 and kinds.count("read") > 1 and kinds.count("seek") == 1
    assert kinds == sorted(kinds, key=("write", "seek", "read").index)
    assert result["sha256"] == sha256(payload).hexdigest()
    assert {path.name: path.read_bytes() for path in tmp_path.iterdir()} == {"sample": payload}


@pytest.mark.parametrize("failure", ["zero_write", "short_read", "link_collision", "parent_sync"])
def test_install_failure_preserves_remaining_names_and_install_state(tmp_path, monkeypatch, failure):
    """설치 전후 실패의 상태와 기존 파일 및 남은 이름을 보존한다."""
    target = tmp_path / "sample"
    if failure == "link_collision":
        target.write_bytes(b"existing")
    real_fsync = os.fsync
    sync_error = OSError("synthetic-private-sync")
    with ledger.open_parent_pair(str(tmp_path / "unused"), str(target)) as parents:
        parent = parents["config_parent_fd"]

        def fsync(fd):
            """부모 동기화에서만 설치 후 실패를 만든다."""
            if fd == parent:
                raise sync_error
            real_fsync(fd)

        with monkeypatch.context() as patch:
            if failure == "zero_write":
                patch.setattr(ledger.os, "write", lambda *_: 0)
            elif failure == "short_read":
                patch.setattr(ledger.os, "read", lambda *_: b"")
            elif failure == "parent_sync":
                patch.setattr(ledger.os, "fsync", fsync)
            with pytest.raises(OSError) as caught:
                ledger.install_verified_bytes(parent, target.name, b"synthetic-payload")
    state = caught.value.ledger_io_state
    assert state["target_name"] == target.name and state["cleanup_error_types"] == []
    assert state["install_attempted"] is (failure in {"link_collision", "parent_sync"})
    assert "synthetic-private" not in repr(state) and "synthetic-payload" not in repr(state)
    temp = tmp_path / state["temp_name"]
    if failure == "parent_sync":
        assert caught.value is sync_error and target.read_bytes() == b"synthetic-payload"
        assert not temp.exists()
    elif failure == "link_collision":
        assert target.read_bytes() == b"existing" and temp.is_file()
    else:
        assert not target.exists() and temp.is_file()


def test_file_fsync_primary_beats_actual_close_then_error(tmp_path, monkeypatch):
    """파일을 실제로 닫고 오류가 나도 fsync 예외와 잔존 증거를 보존한다."""
    primary = OSError("synthetic-private-fsync")
    real_close = os.close
    closed = []

    def fsync(fd):
        """파일 동기화의 최초 오류를 발생시킨다."""
        raise primary

    def close(fd):
        """실제 close 뒤 추가 예외를 발생시키고 중복 호출을 검출한다."""
        closed.append(fd)
        real_close(fd)
        raise PermissionError("synthetic-private-close")

    with ledger.open_parent_pair(str(tmp_path / "unused"), str(tmp_path / "sample")) as parents:
        with monkeypatch.context() as patch:
            patch.setattr(ledger.os, "fsync", fsync)
            patch.setattr(ledger.os, "close", close)
            with pytest.raises(OSError) as caught:
                ledger.install_verified_bytes(parents["config_parent_fd"], "sample", b"synthetic-payload")
    assert caught.value is primary and len(closed) == 1
    state = primary.ledger_io_state
    assert state["cleanup_error_types"] == ["PermissionError"]
    assert state["install_attempted"] is False and not (tmp_path / "sample").exists()
    assert (tmp_path / state["temp_name"]).is_file()
