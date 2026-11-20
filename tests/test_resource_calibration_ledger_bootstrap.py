"""v4 bootstrap 설치 및 실패 경계를 합성 경로에서 시험한다."""

import errno
from hashlib import sha256
from importlib import import_module, util
import os
from pathlib import Path
import stat

import pytest


CHECKOUT = Path(__file__).resolve().parents[1]


def entrypoint(module, function):
    name = f"scripts.resource_calibration_ledger_{module}"
    spec = util.find_spec(name)
    implementation = getattr(import_module(name), function, None) if spec else None
    assert callable(implementation), f"{function} 동작이 구현되어야 한다"
    return implementation


@pytest.fixture
def namespace(tmp_path):
    # 격리 합성 namespace 안에 가짜 보호 경계와 대상 부모를 따로 만든다.
    parents = {}
    for name in ("root", "config", "activation", "locator"):
        parent = tmp_path / f"{name}-parent"
        parent.mkdir(mode=0o700)
        parents[name] = parent
    protected = {}
    for name in ("protected_checkout_roots", "protected_lake_roots", "hermes_cache_roots", "temp_roots"):
        directory = tmp_path / name
        directory.mkdir(mode=0o700)
        protected[name] = [str(directory)]
    code_root = tmp_path / "checkout"
    code_root.mkdir(mode=0o700)
    request = {
        "root_path": str(parents["root"] / "ledger"),
        "config_path": str(parents["config"] / "config.json"),
        "path_decision_id": "synthetic-path-decision",
        "created_at_utc": "2026-01-01T00:00:00Z",
        "tool": {"path": str(CHECKOUT / "scripts/resource_calibration_ledger_bootstrap.py"),
                 "sha256": "a" * 64, "git_commit": "b" * 40},
    }
    issue_request = {
        "activation_path": str(parents["activation"] / "activation.json"),
        "locator_path": str(parents["locator"] / "locator.json"),
        "decision_id": "synthetic-activation-decision",
        "verified_at_utc": "2026-01-01T00:01:00Z",
    }
    return parents, request, issue_request, {"protected_sets": protected, "code_root": str(code_root)}


def bootstrap_run(namespace):
    _, request, _, context = namespace
    return entrypoint("bootstrap", "bootstrap")(request, **context)


def test_bootstrap_installs_exact_owned_files_and_restores_umask(namespace):
    _, request, issue_request, _ = namespace
    previous = os.umask(0o027)
    try:
        result = bootstrap_run(namespace)
        assert os.umask(0o027) == 0o027
    finally:
        os.umask(previous)
    assert result["status"] == "installed_unverified"
    root = Path(request["root_path"])
    config = Path(request["config_path"])
    record = root / "bootstrap-record.json"
    assert set(root.iterdir()) == {record}
    assert set(config.parent.iterdir()) == {config}
    for path, mode in ((root, 0o700), (record, 0o600), (config, 0o600)):
        assert stat.S_IMODE(path.stat().st_mode) == mode
        assert path.stat().st_uid == os.getuid()
    assert result["record_sha256"] == sha256(record.read_bytes()).hexdigest()
    assert result["config_sha256"] == sha256(config.read_bytes()).hexdigest()
    assert (result["root_dev"], result["root_ino"]) == (root.stat().st_dev, root.stat().st_ino)
    assert not any(Path(issue_request[key]).exists() for key in ("activation_path", "locator_path"))


def test_bootstrap_failure_before_record_write_is_reported(namespace, monkeypatch):
    def fail(*args):
        raise OSError(errno.EIO, "private-write-detail")

    monkeypatch.setattr(os, "write", fail)
    result = bootstrap_run(namespace)
    assert result["status"] == "failed_before_install"
    assert result["phase"] == "record.write_temp"
    assert result["error_type"] == "OSError"
    assert "private-write-detail" not in repr(result)
    assert {key: info["state"] for key, info in result["states"].items()} == {
        "root": "present", "record": "absent", "record_tmp": "present",
        "config": "absent", "config_tmp": "absent",
    }


@pytest.mark.parametrize("key", ["root", "config"])
@pytest.mark.parametrize("kind", ["empty", "directory", "file", "symlink", "fifo"])
def test_preexisting_leaf_is_never_changed(namespace, key, kind):
    parents, request, _, _ = namespace
    path = Path(request[f"{key}_path"])
    if kind in ("empty", "directory"):
        path.mkdir()
        if kind == "directory":
            (path / "child").write_bytes(b"synthetic")
    elif kind == "file":
        path.write_bytes(b"synthetic")
    elif kind == "symlink":
        path.symlink_to("missing")
    else:
        os.mkfifo(path)
    before = path.lstat()
    result = bootstrap_run(namespace)
    assert result["status"] == "precheck_failed"
    assert result["states"][key]["ino"] == before.st_ino == path.lstat().st_ino
    assert set(parents[key].iterdir()) == {path}
    assert not list(parents[{"root": "config", "config": "root"}[key]].iterdir())


@pytest.mark.parametrize("key", ["root", "config"])
@pytest.mark.parametrize("violation", ["missing", "symlink", "uid", "group", "other"])
def test_bad_parent_causes_zero_writes(namespace, monkeypatch, key, violation):
    parents, _, _, _ = namespace
    parent = parents[key]
    if violation == "missing":
        parent.rmdir()
    elif violation == "symlink":
        actual = parent.with_suffix(".actual")
        parent.rename(actual)
        parent.symlink_to(actual, target_is_directory=True)
    elif violation == "uid":
        real_fstat = os.fstat
        target = parent.stat()

        def foreign(fd):
            info = real_fstat(fd)
            if (info.st_dev, info.st_ino) == (target.st_dev, target.st_ino):
                fields = list(info)
                fields[4] = os.getuid() + 1
                return os.stat_result(fields)
            return info

        monkeypatch.setattr(os, "fstat", foreign)
    else:
        parent.chmod({"group": 0o720, "other": 0o702}[violation])
    assert bootstrap_run(namespace)["status"] == "precheck_failed"
    assert all(not list(directory.iterdir()) for directory in parents.values() if directory.exists())


@pytest.mark.parametrize("key", ["root", "config"])
@pytest.mark.parametrize("protected", [
    "protected_checkout_roots", "protected_lake_roots", "hermes_cache_roots", "temp_roots", "code_root",
])
def test_protected_path_rejected(namespace, key, protected):
    parents, request, _, context = namespace
    forbidden = (context["code_root"] if protected == "code_root"
                 else context["protected_sets"][protected][0])
    request[f"{key}_path"] = str(Path(forbidden) / "leaf")
    assert bootstrap_run(namespace)["status"] == "precheck_failed"
    assert all(not list(parent.iterdir()) for parent in [*parents.values(), Path(forbidden)])


@pytest.mark.parametrize("relation", ["same", "config_in_root", "root_in_config"])
def test_overlapping_paths_rejected(namespace, relation):
    parents, request, _, _ = namespace
    root = request["root_path"]
    if relation == "same":
        request["config_path"] = root
    elif relation == "config_in_root":
        request["config_path"] = root + "/nested"
    else:
        request["config_path"] = str(Path(root).parent)
    result = bootstrap_run(namespace)
    assert result["status"] == "precheck_failed"
    assert result["phase"] == "validate_request"
    assert all(not list(path.iterdir()) for path in parents.values())


def test_second_bootstrap_refuses_existing_installation(namespace):
    result = bootstrap_run(namespace)
    assert result["status"] == "installed_unverified"
    config = Path(result["config_path"])
    original = config.read_bytes()
    assert bootstrap_run(namespace)["status"] == "precheck_failed"
    assert config.read_bytes() == original


@pytest.mark.parametrize("replacement", ["directory", "symlink"])
def test_both_parent_fds_are_pinned_before_mkdir(namespace, monkeypatch, replacement):
    parents, request, _, _ = namespace
    original_mkdir = os.mkdir
    moved = {key: parents[key].with_suffix(".held") for key in ("root", "config")}

    def replace_parents(name, mode, *, dir_fd):
        for key, holding in moved.items():
            parent = parents[key]
            parent.rename(holding)
            if replacement == "directory":
                original_mkdir(parent, 0o700)
            else:
                parent.symlink_to(parents["activation"], target_is_directory=True)
        original_mkdir(name, mode, dir_fd=dir_fd)

    monkeypatch.setattr(os, "mkdir", replace_parents)
    assert bootstrap_run(namespace)["status"] == "installed_unverified"
    for key, holding in moved.items():
        assert not list(parents[key].iterdir())
        assert (holding / Path(request[f"{key}_path"]).name).exists()


@pytest.mark.parametrize(("fault", "phase", "record_state", "config_state", "temp_state"), [
    ("record_fsync", "record.fsync_temp", "absent", "absent", "absent"),
    ("config_write", "config.write_temp", "present", "absent", "present"),
    ("config_link", "config.link_target", "present", "absent", "present"),
    ("config_identity", "config.verify_target", "present", "present", "present"),
    ("config_unlink", "config.unlink_temp", "present", "present", "present"),
    ("config_fsync", "config.fsync_parent", "present", "present", "absent"),
])
def test_config_attempt_controls_failure_status(namespace, monkeypatch, fault, phase,
                                                record_state, config_state, temp_state):
    parents, request, _, _ = namespace
    target = Path(request["config_path"]).name
    config_inode = parents["config"].stat().st_ino
    real_fsync, real_write, real_link = os.fsync, os.write, os.link
    real_stat, real_unlink = os.stat, os.unlink
    hit = []

    def fail():
        hit.append(fault)
        raise OSError(errno.EIO, "injected")

    def fsync(fd):
        info = os.fstat(fd)
        if fault == "record_fsync" and stat.S_ISREG(info.st_mode) and not hit:
            fail()
        if fault == "config_fsync" and info.st_ino == config_inode:
            fail()
        return real_fsync(fd)

    def write(fd, payload):
        if fault == "config_write" and b"elp-calibration-ledger-config/v1" in bytes(payload):
            fail()
        return real_write(fd, payload)

    def link(source, destination, **kwargs):
        if destination == target and fault == "config_link":
            fail()
        return real_link(source, destination, **kwargs)

    def observed_stat(path, *args, **kwargs):
        info = real_stat(path, *args, **kwargs)
        if fault == "config_identity" and path == target and not hit:
            fields = list(info)
            fields[1] += 1
            hit.append(fault)
            return os.stat_result(fields)
        return info

    def unlink(path, *, dir_fd=None):
        if fault == "config_unlink" and dir_fd is not None and os.fstat(dir_fd).st_ino == config_inode:
            fail()
        return real_unlink(path, dir_fd=dir_fd)

    monkeypatch.setattr(os, "fsync", fsync)
    monkeypatch.setattr(os, "write", write)
    monkeypatch.setattr(os, "link", link)
    monkeypatch.setattr(os, "stat", observed_stat)
    monkeypatch.setattr(os, "unlink", unlink)
    result = bootstrap_run(namespace)
    assert hit == [fault]
    assert result["phase"] == phase
    assert result["status"] == ("failed_before_install" if fault in ("record_fsync", "config_write")
                                else "install_attempted_unknown")
    assert result["states"]["record"]["state"] == record_state
    assert result["states"]["config"]["state"] == config_state
    assert result["states"]["config_tmp"]["state"] == temp_state
    assert len(list(parents["config"].iterdir())) == (config_state == "present") + (temp_state == "present")


def test_failure_keeps_primary_cleanup_and_failed_requery_separate(namespace, monkeypatch):
    real_write, real_close, real_stat = os.write, os.close, os.stat
    failed_fd = None

    def write(fd, payload):
        nonlocal failed_fd
        if b"elp-calibration-ledger-config/v1" in bytes(payload):
            failed_fd = fd
            raise OSError(errno.EIO, "private-primary")
        return real_write(fd, payload)

    def close(fd):
        real_close(fd)
        if fd == failed_fd:
            raise RuntimeError("private-close")

    def query(path, *args, **kwargs):
        if failed_fd is not None and str(path).startswith(".ledger-"):
            raise PermissionError("private-requery")
        return real_stat(path, *args, **kwargs)

    monkeypatch.setattr(os, "write", write)
    monkeypatch.setattr(os, "close", close)
    monkeypatch.setattr(os, "stat", query)
    result = bootstrap_run(namespace)
    assert result["status"] == "failed_before_install"
    assert result["phase"] == "config.write_temp"
    assert result["error_type"] == "OSError"
    assert result["cleanup_error_types"] == ["RuntimeError"]
    assert result["states"]["config_tmp"] == {"state": "unknown", "error_type": "PermissionError"}
    assert result["states"]["record"]["state"] == "present"
    assert "private-" not in repr(result)


def test_root_requery_failure_does_not_hide_independently_held_record(namespace, monkeypatch):
    parents, request, _, _ = namespace
    root_name = Path(request["root_path"]).name
    config_ino = parents["config"].stat().st_ino
    real_fsync, real_stat = os.fsync, os.stat
    failed = False

    def fsync(fd):
        nonlocal failed
        if os.fstat(fd).st_ino == config_ino:
            failed = True
            raise OSError("initial")
        real_fsync(fd)

    def query(path, *args, **kwargs):
        if failed and path == root_name and kwargs.get("dir_fd") is not None:
            raise PermissionError("observation")
        return real_stat(path, *args, **kwargs)

    monkeypatch.setattr(os, "fsync", fsync)
    monkeypatch.setattr(os, "stat", query)
    result = bootstrap_run(namespace)
    assert result["status"] == "install_attempted_unknown"
    assert result["phase"] == "config.fsync_parent"
    assert result["states"]["root"] == {"state": "unknown", "error_type": "PermissionError"}
    assert result["states"]["record"]["state"] == "present"
    assert result["states"]["config"]["state"] == "present"


A3_ENTRY_KINDS = ("file", "symlink", "broken_symlink", "fifo", "directory")


def make_a3_entry(parent, kind):
    """같은 이름 규칙에 걸리는 여러 종류의 합성 엔트리를 만든다."""
    entry = parent / ".ledger-synthetic.tmp"
    if kind == "file":
        entry.write_bytes(b"synthetic-residue")
    elif kind == "symlink":
        target = parent / "synthetic-target"
        target.write_bytes(b"synthetic-target")
        entry.symlink_to(target.name)
    elif kind == "broken_symlink":
        entry.symlink_to("synthetic-missing")
    elif kind == "fifo":
        os.mkfifo(entry)
    else:
        entry.mkdir()
        (entry / "child").write_bytes(b"synthetic-child")
    return entry


def watch_a3_writes(monkeypatch, entry=None):
    """경계 검사 중 단 한 번의 파일 변경 시도도 기록한다."""
    attempts = []
    real_open = os.open

    def open_file(path, flags, *args, **kwargs):
        if (entry is not None and path in (entry, str(entry), entry.name)) or flags & (
            os.O_CREAT | os.O_TRUNC | os.O_WRONLY | os.O_RDWR
        ):
            attempts.append("open")
            raise AssertionError("경계 검사 중 파일 열기 시도")
        return real_open(path, flags, *args, **kwargs)

    def mutation(name):
        def forbidden(*args, **kwargs):
            attempts.append(name)
            raise AssertionError("경계 검사 중 파일 변경 시도")
        return forbidden

    monkeypatch.setattr(os, "open", open_file)
    for name in ("mkdir", "write", "link", "unlink"):
        monkeypatch.setattr(os, name, mutation(name))
    return attempts


def a3_residue_snapshot(parent):
    """읽기 시각을 제외하고 합성 잔존 객체의 이름·속성·내용을 기록한다."""
    result = {}
    for path in parent.rglob("*"):
        info = path.lstat()
        value = None
        if stat.S_ISREG(info.st_mode):
            value = path.read_bytes()
        elif stat.S_ISLNK(info.st_mode):
            value = os.readlink(path)
        result[path] = (info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns, value)
    return result


@pytest.mark.parametrize("kind", A3_ENTRY_KINDS)
def test_a3_bootstrap_rejects_any_matching_config_parent_name(namespace, monkeypatch, kind):
    parents, _, _, _ = namespace
    entry = make_a3_entry(parents["config"], kind)
    before = a3_residue_snapshot(parents["config"])
    with monkeypatch.context() as patch:
        attempts = watch_a3_writes(patch, entry)
        result = bootstrap_run(namespace)
    assert result["status"] == "precheck_failed"
    assert result["phase"] == "scan_config_parent"
    assert not attempts
    assert result["states"]["root"]["state"] == result["states"]["config"]["state"] == "absent"
    assert a3_residue_snapshot(parents["config"]) == before
    assert not list(parents["root"].iterdir())


@pytest.mark.parametrize("compound", [False, True])
def test_a3_bootstrap_rejects_config_parent_enumeration_error(namespace, monkeypatch, compound):
    parents, request, _, _ = namespace
    inode = parents["config"].stat().st_ino
    root_name = Path(request["root_path"]).name
    real_close, real_stat = os.close, os.stat
    scans = []

    def listdir(fd):
        assert os.fstat(fd).st_ino == inode
        scans.append(fd)
        raise PermissionError("private-enumeration-detail")

    def close(fd):
        real_close(fd)
        if compound and scans == [fd]:
            raise RuntimeError("private-cleanup-detail")

    def query(path, *args, **kwargs):
        if compound and scans and path == root_name:
            raise OSError("private-requery-detail")
        return real_stat(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        attempts = watch_a3_writes(patch)
        patch.setattr(os, "listdir", listdir)
        patch.setattr(os, "close", close)
        patch.setattr(os, "stat", query)
        result = bootstrap_run(namespace)
    assert result["status"] == "precheck_failed"
    assert result["phase"] == "scan_config_parent"
    assert result["error_type"] == "PermissionError"
    assert result["cleanup_error_types"] == (["RuntimeError"] if compound else [])
    assert result["states"]["root"] == (
        {"state": "unknown", "error_type": "OSError"} if compound else {"state": "absent"}
    )
    assert result["states"]["config"] == {"state": "absent"}
    assert "private-" not in repr(result)
    assert len(scans) == 1
    assert not attempts
    assert not any(list(parent.iterdir()) for parent in parents.values())


def test_a3_existing_empty_root_is_refused_before_enumeration(namespace, monkeypatch):
    parents, request, _, _ = namespace
    root = Path(request["root_path"])
    root.mkdir(mode=0o700)
    before = root.lstat()

    def listdir(*args):
        pytest.fail("기존 root가 있으면 열거까지 진행하지 않는다")

    with monkeypatch.context() as patch:
        attempts = watch_a3_writes(patch)
        patch.setattr(os, "listdir", listdir)
        result = bootstrap_run(namespace)
    assert result["status"] == "precheck_failed"
    assert result["phase"] == "check_root_absent"
    assert not attempts
    assert root.lstat() == before
    assert not list(root.iterdir()) and not list(parents["config"].iterdir())


def test_a3_absent_root_and_nonmatching_names_allow_bootstrap(namespace, monkeypatch):
    parents, request, _, _ = namespace
    root = Path(request["root_path"])
    assert not root.exists()
    existing = [parents["config"] / name for name in (".ledger-info", ".ledger-residue.tmp.bak", "ledger-a.tmp")]
    for path in existing:
        path.write_bytes(b"unrelated")
    real_listdir = os.listdir
    config_inode = parents["config"].stat().st_ino

    def listdir(fd):
        assert os.fstat(fd).st_ino == config_inode
        assert not root.exists()
        return real_listdir(fd)

    with monkeypatch.context() as patch:
        patch.setattr(os, "listdir", listdir)
        result = bootstrap_run(namespace)
    assert result["status"] == "installed_unverified"
    assert all(path.read_bytes() == b"unrelated" for path in existing)
