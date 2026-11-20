"""Checkout의 공통 fd I/O를 임시 파일로만 검증한다."""

import errno
from hashlib import sha256
import importlib
import os
from pathlib import Path
import stat
from types import SimpleNamespace

import pytest


@pytest.fixture
def ledger():
    """현재 checkout의 공개 공통 모듈만 시험한다."""
    module = importlib.import_module("scripts.resource_calibration_ledger")
    checkout = Path(__file__).resolve().parents[1]
    assert Path(module.__file__).resolve() == checkout / "scripts/resource_calibration_ledger.py"
    return module


@pytest.fixture
def parents(tmp_path):
    """이름 교체를 독립 검증할 일반 부모 두 개를 만든다."""
    root = tmp_path / "left"
    config = tmp_path / "right"
    root.mkdir(mode=0o700)
    config.mkdir(mode=0o700)
    return root, config


def test_open_parent_pair_holds_original_directories_across_replacement(ledger, parents, tmp_path):
    """두 부모를 열린 채로 유지하고 교체된 경로에는 쓰지 않는다."""
    root, config = parents
    original = (root.stat(), config.stat())
    replacement = tmp_path / "replacement"
    replacement.mkdir(mode=0o700)
    with ledger.open_parent_pair(str(root / "one.bin"), str(config / "two.bin")) as pair:
        descriptors = (pair["root_parent_fd"], pair["config_parent_fd"])
        assert pair["root_name"] == "one.bin" and pair["config_name"] == "two.bin"
        moved = (tmp_path / "held-left", tmp_path / "held-right")
        for parent, name in zip(parents, moved, strict=True):
            parent.rename(name)
            parent.symlink_to(replacement, target_is_directory=True)
        for index, (fd, expected) in enumerate(zip(descriptors, original, strict=True)):
            held = os.fstat(fd)
            assert (held.st_dev, held.st_ino) == (expected.st_dev, expected.st_ino)
            name = pair[("root_name", "config_name")[index]]
            ledger.install_verified_bytes(fd, name, bytes([index]))
            assert (moved[index] / name).read_bytes() == bytes([index])
            assert os.fstat(descriptors[1 - index]).st_ino == original[1 - index].st_ino
    assert not list(replacement.iterdir())
    for fd in descriptors:
        with pytest.raises(OSError) as failure:
            os.fstat(fd)
        assert failure.value.errno == errno.EBADF


@pytest.mark.parametrize("fault", ["missing", "symlink", "ancestor-symlink", "group-write", "other-write", "owner"])
def test_open_parent_pair_rejects_ineligible_second_parent(ledger, parents, tmp_path, monkeypatch, fault):
    """두 번째 부모의 사전 검사 실패 때 호출부 진입과 첫 부모 fd 누수를 막는다."""
    root, config = parents
    real_fstat, real_open, real_close = os.fstat, os.open, os.close
    info = config.stat()
    opens, closes = [], []
    if fault == "missing":
        config.rmdir()
    elif fault in {"symlink", "ancestor-symlink"}:
        alias = tmp_path / "alias"
        alias.symlink_to(config, target_is_directory=True)
        if fault == "ancestor-symlink":
            (config / "nested").mkdir(mode=0o700)
            alias /= "nested"
        config = alias
    elif fault in {"group-write", "other-write"}:
        config.chmod(0o720 if fault == "group-write" else 0o702)

    def fstat(fd):
        """현재 UID를 바꾸지 않고 두 번째 디렉터리의 잘못된 소유자를 흉내 낸다."""
        observed = real_fstat(fd)
        if fault == "owner" and (observed.st_dev, observed.st_ino) == (info.st_dev, info.st_ino):
            return SimpleNamespace(st_mode=observed.st_mode, st_uid=os.getuid() + 1,
                                   st_dev=observed.st_dev, st_ino=observed.st_ino)
        return observed

    def track_open(*args, **kwargs):
        """경로 검사 중 확보한 fd를 inode와 함께 기록한다."""
        fd = real_open(*args, **kwargs)
        opened = real_fstat(fd)
        opens.append((fd, opened.st_dev, opened.st_ino))
        return fd

    def track_close(fd):
        """fd 번호가 재사용되더라도 열린 파일의 동일성으로 닫힘을 대조한다."""
        opened = real_fstat(fd)
        closes.append((fd, opened.st_dev, opened.st_ino))
        real_close(fd)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fstat", fstat)
        patch.setattr(os, "open", track_open)
        patch.setattr(os, "close", track_close)
        with pytest.raises((OSError, ValueError)):
            with ledger.open_parent_pair(str(root / "unused"), str(config / "unused")):
                pytest.fail("잘못된 부모로 호출부에 진입했습니다")
    assert sorted(opens) == sorted(closes)
    assert not list(root.iterdir()) and not (config / "unused").exists()


def test_install_reads_verified_bytes_through_same_rdwr_descriptor(ledger, parents, monkeypatch):
    """배타 temp의 쓰기·동기화·되감기·읽기와 링크 파일의 동일성을 확인한다."""
    root, _ = parents
    payload = b"synthetic\x00fd bytes\xff"
    target = "payload.bin"
    calls = []
    parent_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        with monkeypatch.context() as patch:
            for name in ("open", "write", "fsync", "lseek", "read", "link", "unlink", "close"):
                original = getattr(os, name)

                def track(*args, _name=name, _original=original, **kwargs):
                    """성공 경로의 실제 호출과 fd를 추적한다."""
                    if _name == "write" and not any(call[0] == "write" for call in calls):
                        result = _original(args[0], args[1][:4])
                    else:
                        result = _original(*args, **kwargs)
                    calls.append((_name, args, kwargs, result))
                    return result

                patch.setattr(os, name, track)
            verified = ledger.install_verified_bytes(parent_fd, target, payload)
    finally:
        os.close(parent_fd)
    installed = (root / target).stat()
    assert verified == {"sha256": sha256(payload).hexdigest(), "dev": installed.st_dev,
                        "ino": installed.st_ino, "size": len(payload)}
    assert (root / target).read_bytes() == payload and stat.S_IMODE(installed.st_mode) == 0o600
    assert set(p.name for p in root.iterdir()) == {target}
    entries = [call for call in calls if call[0] == "open"]
    assert len(entries) == 1
    _, (_, flags, *_), keywords, file_fd = entries[0]
    assert flags & os.O_ACCMODE == os.O_RDWR
    assert flags & os.O_EXCL and flags & os.O_CREAT and flags & os.O_NOFOLLOW
    assert keywords["dir_fd"] == parent_fd

    def position(name, fd=None):
        """필수 단계의 순서를 찾고 동일 fd 조건을 적용한다."""
        return next(index for index, (observed, args, _, _) in enumerate(calls)
                    if observed == name and (fd is None or args[0] == fd))

    assert (position("write", file_fd) < position("fsync", file_fd) < position("lseek", file_fd)
            < position("read", file_fd) < position("link") < position("unlink")
            < position("fsync", parent_fd) < position("close", file_fd))
    assert calls[position("lseek", file_fd)][1] == (file_fd, 0, os.SEEK_SET)
    assert all(args[0] == file_fd for name, args, _, _ in calls if name in {"read", "write"})
    assert len([call for call in calls if call[0] == "close" and call[1] == (file_fd,)]) == 1


def test_install_detects_target_identity_change_and_preserves_both_names(ledger, parents, monkeypatch):
    """링크 뒤 보고된 dev/ino가 파일 fd와 다를 때 unlink 전에 멈춘다."""
    root, config = parents
    target = root / "payload.bin"
    real_stat = os.stat
    other = config.stat()

    def mismatched_stat(path, *args, **kwargs):
        """파일 교체 없이 합성 이름의 동일성 불일치만 만든다."""
        found = real_stat(path, *args, **kwargs)
        if path == target.name:
            return SimpleNamespace(st_dev=other.st_dev, st_ino=other.st_ino)
        return found

    parent_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        with monkeypatch.context() as patch:
            patch.setattr(os, "stat", mismatched_stat)
            with pytest.raises((OSError, ValueError)) as failure:
                ledger.install_verified_bytes(parent_fd, target.name, b"retained")
    finally:
        os.close(parent_fd)
    state = failure.value.ledger_io_state
    assert state["install_attempted"] is True
    assert target.read_bytes() == (root / state["temp_name"]).read_bytes() == b"retained"


def test_install_rejects_same_size_byte_corruption_before_link(ledger, parents, monkeypatch):
    """크기가 같아도 검증한 바이트가 요청 바이트와 다르면 설치하지 않는다."""
    root, config = parents
    target = root / "payload.bin"
    real_write = os.write

    def write_corrupted(fd, payload):
        """동일한 크기의 다른 바이트를 실제 임시 파일에 기록한다."""
        return real_write(fd, b"B" * len(payload))

    with ledger.open_parent_pair(str(target), str(config / "unused")) as pair:
        with monkeypatch.context() as patch:
            patch.setattr(os, "write", write_corrupted)
            with pytest.raises(OSError) as failure:
                ledger.install_verified_bytes(pair["root_parent_fd"], target.name, b"AAA")
    state = failure.value.ledger_io_state
    assert state["install_attempted"] is False
    assert not target.exists() and (root / state["temp_name"]).read_bytes() == b"BBB"


@pytest.mark.parametrize("kind", ["file", "symlink", "fifo"])
def test_install_refuses_existing_target_and_retains_temporary_bytes(ledger, parents, kind):
    """기존 이름과 심볼릭 링크 목적지를 그대로 두며 실패 이후 temp를 보존한다."""
    root, config = parents
    existing = root / "existing"
    victim = config / "victim"
    victim.write_bytes(b"unchanged")
    if kind == "file":
        existing.write_bytes(b"existing")
    elif kind == "symlink":
        existing.symlink_to(victim)
    else:
        os.mkfifo(existing, 0o600)
    initial = existing.lstat()
    with ledger.open_parent_pair(str(existing), str(config / "unused")) as pair:
        with pytest.raises(FileExistsError) as failure:
            ledger.install_verified_bytes(pair["root_parent_fd"], existing.name, b"new bytes")
    assert existing.lstat() == initial and victim.read_bytes() == b"unchanged"
    if kind == "file":
        assert existing.read_bytes() == b"existing"
    state = failure.value.ledger_io_state
    assert state["install_attempted"] is True and state["target_name"] == existing.name
    assert (root / state["temp_name"]).read_bytes() == b"new bytes"


@pytest.mark.parametrize("stage, attempted, leaves_target, leaves_temp", [
    ("file-fsync", False, False, True),
    ("link", True, False, True),
    ("identity-requery", True, True, True),
    ("unlink", True, True, True),
    ("parent-fsync", True, True, False),
    ("close", True, True, False),
    ("file-fsync-and-close", False, False, True),
])
def test_install_failure_preserves_primary_state_and_visible_entries(
    ledger, parents, monkeypatch, stage, attempted, leaves_target, leaves_temp,
):
    """각 실패 경계에서 원 예외와 생긴 이름을 유지하고 정리 오류 유형만 덧붙인다."""
    root, config = parents
    target = root / "payload.bin"
    payload = b"synthetic-private-payload"
    primary = RuntimeError("synthetic-private-primary")
    secondary = PermissionError("synthetic-private-close")
    events = []
    real_fsync, real_link, real_stat = os.fsync, os.link, os.stat
    real_unlink, real_close = os.unlink, os.close

    with ledger.open_parent_pair(str(target), str(config / "unused")) as pair:
        parent_fd = pair["root_parent_fd"]

        def fsync(fd):
            """파일과 부모의 동기화 실패를 구분한다."""
            event = "parent-fsync" if fd == parent_fd else "file-fsync"
            events.append(event)
            if stage == event or (event == "file-fsync" and stage == "file-fsync-and-close"):
                raise primary
            return real_fsync(fd)

        def link(source, destination, *, src_dir_fd, dst_dir_fd, **kwargs):
            """두 이름이 확보한 같은 부모 fd 아래에 있는지 확인한다."""
            assert src_dir_fd == dst_dir_fd == parent_fd and destination == target.name
            assert kwargs.get("follow_symlinks") is False
            events.append("link")
            if stage == "link":
                raise primary
            return real_link(source, destination, src_dir_fd=src_dir_fd, dst_dir_fd=dst_dir_fd, **kwargs)

        def stat_name(path, *args, **kwargs):
            """설치 뒤 이름과 열린 파일의 동일성을 확인하는 재조회에만 오류를 주입한다."""
            if path == target.name and "link" in events:
                assert kwargs.get("dir_fd") == parent_fd and kwargs.get("follow_symlinks") is False
                events.append("identity-requery")
                if stage == "identity-requery":
                    raise primary
            return real_stat(path, *args, **kwargs)

        def unlink(path, *, dir_fd):
            """실패 때 자동 삭제하지 않는지, 성공 단계에서는 정상 temp만 지우는지 확인한다."""
            assert dir_fd == parent_fd and path != target.name
            events.append("unlink")
            if stage == "unlink":
                raise primary
            return real_unlink(path, dir_fd=dir_fd)

        def close(fd):
            """정리 오류는 실제 닫힘 뒤 주입해 중복 close를 검출한다."""
            assert fd != parent_fd
            events.append("close")
            real_close(fd)
            if stage == "close":
                raise primary
            if stage == "file-fsync-and-close":
                raise secondary

        with monkeypatch.context() as patch:
            for name, fake in (("fsync", fsync), ("link", link), ("stat", stat_name),
                               ("unlink", unlink), ("close", close)):
                patch.setattr(os, name, fake)
            with pytest.raises(RuntimeError) as failure:
                ledger.install_verified_bytes(parent_fd, target.name, payload)
        assert failure.value is primary
        assert stat.S_ISDIR(os.fstat(parent_fd).st_mode)

    state = primary.ledger_io_state
    assert state["install_attempted"] is attempted and state["target_name"] == target.name
    assert type(state["phase"]) is str and state["phase"]
    assert not any(private in repr(state) for private in (str(primary), str(secondary), payload.decode()))
    cleanup = state["cleanup_error_types"]
    if stage == "file-fsync-and-close":
        assert "PermissionError" in repr(cleanup)
    elif stage != "close":
        assert not cleanup
    temp = root / state["temp_name"]
    assert temp.parent == root and temp != target
    assert {p.name for p in root.iterdir()} == ({target.name} if leaves_target else set()) | (
        {temp.name} if leaves_temp else set()
    )
    if leaves_target:
        assert target.read_bytes() == payload
    if leaves_temp:
        assert temp.read_bytes() == payload
    order = ["file-fsync", "link", "identity-requery", "unlink", "parent-fsync", "close"]
    failed_at = "file-fsync" if stage == "file-fsync-and-close" else stage
    assert events == order[:order.index(failed_at) + 1] + ([] if stage == "close" else ["close"])


def test_parent_pair_preserves_body_error_after_both_parent_close_failures(ledger, parents, monkeypatch):
    """두 부모의 닫기 오류가 호출부의 원래 예외 객체를 바꾸지 않는다."""
    root, config = parents
    original = OSError("synthetic-private-body")
    real_close = os.close
    closed = []

    def close(fd):
        """닫은 뒤 각 부모 정리 실패를 주입한다."""
        closed.append(fd)
        real_close(fd)
        raise PermissionError("synthetic-private-parent-close")

    with monkeypatch.context() as patch:
        with pytest.raises(OSError) as failure:
            with ledger.open_parent_pair(str(root / "one"), str(config / "two")) as pair:
                descriptors = (pair["root_parent_fd"], pair["config_parent_fd"])
                patch.setattr(os, "close", close)
                raise original
    assert failure.value is original and sorted(closed) == sorted(descriptors)
    state = original.ledger_io_state
    assert "PermissionError" in repr(state["cleanup_error_types"])
    assert "synthetic-private" not in repr(state)
