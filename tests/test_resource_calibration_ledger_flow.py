"""합성 발급 결과와 읽기 전용 검증을 실제 공통 API로 연결한다."""

from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from scripts import resource_calibration_ledger as common
from test_resource_calibration_ledger_activation import issue
from test_resource_calibration_ledger_bootstrap import (
    A3_ENTRY_KINDS, CHECKOUT, a3_residue_snapshot, bootstrap_run, make_a3_entry, namespace, watch_a3_writes,
)


def readonly_context(namespace):
    _, bootstrap_request, issue_request, policy = namespace
    return {
        **policy,
        "locator_path": issue_request["locator_path"],
        "config_path": bootstrap_request["config_path"],
        "path_decision_id": bootstrap_request["path_decision_id"],
    }


def snapshot(namespace):
    parents, _, _, _ = namespace
    return {
        path: (path.lstat().st_ino, path.lstat().st_mode, path.lstat().st_mtime_ns,
               path.read_bytes() if path.is_file() and not path.is_symlink() else None)
        for parent in parents.values() for path in parent.rglob("*")
    }


def test_installed_unverified_to_issued_to_readonly(namespace):
    report = bootstrap_run(namespace)
    assert report["status"] == "installed_unverified"
    context = readonly_context(namespace)
    before = snapshot(namespace)
    with pytest.raises((OSError, ValueError)):
        with common.verify_activated_ledger(context):
            pytest.fail("locator 없이 검증할 수 없다")
    assert snapshot(namespace) == before

    issued = issue(namespace, report)
    assert issued["status"] == "issued"
    assert issued["receipt_eligible"] is True
    for kind in ("activation", "locator"):
        raw = Path(issued[f"{kind}_path"]).read_bytes()
        assert issued[f"{kind}_sha256"] == sha256(raw).hexdigest()
        common.parse_document(kind, raw)
    before = snapshot(namespace)
    with common.verify_activated_ledger(context) as verified:
        info = os.fstat(verified["root_fd"])
        assert (info.st_dev, info.st_ino) == (report["root_dev"], report["root_ino"])
    assert snapshot(namespace) == before


@pytest.mark.parametrize("fault", [
    "locator_missing", "locator_schema", "activation_missing", "activation_digest",
    "activation_type", "config_missing", "config_digest", "root_missing", "root_identity",
    "root_mode", "root_symlink", "record_digest", "record_schema", "record_type",
    "record_uid", "record_root", "record_config", "record_decision",
])
def test_readonly_refuses_invalid_chain_without_creating_anything(namespace, fault):
    parents, _, request, _ = namespace
    report = bootstrap_run(namespace)
    assert issue(namespace, report)["status"] == "issued"
    locator = Path(request["locator_path"])
    activation = Path(request["activation_path"])
    config = Path(report["config_path"])
    root = Path(report["root_path"])
    record = Path(report["record_path"])

    def replace_json(path, document):
        raw = json.dumps(document).encode()
        path.write_bytes(raw)
        return sha256(raw).hexdigest()

    if fault == "locator_missing":
        locator.unlink()
    elif fault == "locator_schema":
        replace_json(locator, {**json.loads(locator.read_bytes()), "schema": "unknown"})
    elif fault == "activation_missing":
        activation.unlink()
    elif fault == "activation_digest":
        activation.write_bytes(activation.read_bytes() + b" ")
    elif fault == "activation_type":
        digest = replace_json(activation, {**json.loads(activation.read_bytes()), "root_ino": True})
        replace_json(locator, {**json.loads(locator.read_bytes()), "activation_sha256": digest})
    elif fault == "config_missing":
        config.unlink()
    elif fault == "config_digest":
        config.write_bytes(config.read_bytes() + b" ")
    elif fault == "root_missing":
        root.rename(parents["root"] / "held")
    elif fault == "root_identity":
        root.rename(parents["root"] / "held")
        root.mkdir(mode=0o700)
    elif fault == "root_mode":
        root.chmod(0o750)
    elif fault == "root_symlink":
        moved = parents["root"] / "held"
        root.rename(moved)
        root.symlink_to(moved, target_is_directory=True)
    elif fault == "record_digest":
        record.write_bytes(record.read_bytes() + b" ")
    else:
        # 해시를 모두 맞춰도 record 필드 자체나 다른 문서와의 결합이 틀리면 거부한다.
        key, value = {
            "record_schema": ("schema", "unknown"),
            "record_type": ("uid", True),
            "record_uid": ("uid", os.getuid() + 1),
            "record_root": ("root", str(parents["root"] / "other")),
            "record_config": ("config_path", str(parents["config"] / "other")),
            "record_decision": ("path_decision_id", "other-decision"),
        }[fault]
        record_hash = replace_json(record, {**json.loads(record.read_bytes()), key: value})
        config_hash = replace_json(config, {
            **json.loads(config.read_bytes()), "bootstrap_record_sha256": record_hash,
        })
        activation_hash = replace_json(activation, {
            **json.loads(activation.read_bytes()), "record_sha256": record_hash,
            "config_sha256": config_hash,
        })
        replace_json(locator, {**json.loads(locator.read_bytes()), "activation_sha256": activation_hash})

    before = snapshot(namespace)
    with pytest.raises((OSError, ValueError)):
        with common.verify_activated_ledger(readonly_context(namespace)):
            pytest.fail(f"검증이 {fault} 상태를 거부해야 한다")
    assert snapshot(namespace) == before


def test_context_alone_selects_locator_even_with_other_cwd_and_receipt_inputs(namespace, monkeypatch):
    parents, _, request, _ = namespace
    report = bootstrap_run(namespace)
    assert issue(namespace, report)["status"] == "issued"
    context = readonly_context(namespace)
    locator = Path(request["locator_path"])
    outside_context = parents["activation"] / locator.name
    locator.rename(outside_context)
    monkeypatch.chdir(outside_context.parent)
    monkeypatch.setattr(sys, "argv", ["synthetic", "--locator", str(outside_context)])
    monkeypatch.setenv("HOME", str(outside_context.parent))
    monkeypatch.setenv("TMPDIR", str(outside_context.parent))
    context["receipt"] = {"locator_path": str(outside_context), "root": report["root_path"]}
    before = snapshot(namespace)
    with pytest.raises((OSError, ValueError)):
        with common.verify_activated_ledger(context):
            pytest.fail("고정 locator가 없는 context는 거부해야 한다")
    assert snapshot(namespace) == before


def test_failed_config_sync_cannot_activate(namespace, monkeypatch):
    parents, _, _, _ = namespace
    real_fsync = os.fsync
    config_parent_ino = parents["config"].stat().st_ino

    def fsync(fd):
        if os.fstat(fd).st_ino == config_parent_ino:
            raise OSError("synthetic-config-parent-fsync")
        real_fsync(fd)

    monkeypatch.setattr(os, "fsync", fsync)
    status = bootstrap_run(namespace)
    assert status["status"] == "install_attempted_unknown"
    assert status["states"]["config"]["state"] == "present"
    assert issue(namespace, status)["receipt_eligible"] is False
    with pytest.raises((OSError, ValueError)):
        with common.verify_activated_ledger(readonly_context(namespace)):
            pytest.fail("설정만 남은 ledger의 검증 진입이 거부되어야 한다")


def test_late_issuance_failure_has_valid_files_but_no_receipt_eligibility(namespace, monkeypatch):
    parents, _, _, _ = namespace
    summary = bootstrap_run(namespace)
    real_fsync = os.fsync
    locator_parent_ino = parents["locator"].stat().st_ino

    def fail_last_parent(fd):
        if os.fstat(fd).st_ino == locator_parent_ino:
            raise OSError("synthetic-locator-parent-fsync")
        real_fsync(fd)

    monkeypatch.setattr(os, "fsync", fail_last_parent)
    result = issue(namespace, summary)
    assert result["status"] == "activation_issue_unknown"
    assert result["receipt_eligible"] is False
    assert result["states"]["locator"]["state"] == "present"
    with common.verify_activated_ledger(readonly_context(namespace)) as verified:
        assert os.fstat(verified["root_fd"]).st_ino == summary["root_ino"]


@pytest.mark.parametrize("section", ["root", "config"])
@pytest.mark.parametrize("kind", A3_ENTRY_KINDS)
def test_a3_preissue_refuses_residue_by_name_without_opening(namespace, monkeypatch, section, kind):
    parents, _, _, _ = namespace
    summary = bootstrap_run(namespace)
    assert summary["status"] == "installed_unverified"
    parent = Path(summary["root_path"]) if section == "root" else parents["config"]
    entry = make_a3_entry(parent, kind)
    before = a3_residue_snapshot(parent)
    with monkeypatch.context() as patch:
        attempts = watch_a3_writes(patch, entry)
        result = issue(namespace, summary)
    assert result["status"] == "activation_issue_unknown"
    assert result["phase"] == "verify_installed_bootstrap"
    assert result["error_type"] == "ValueError"
    assert result["receipt_eligible"] is False
    assert not attempts
    assert a3_residue_snapshot(parent) == before
    assert all(not list(parents[key].iterdir()) for key in ("activation", "locator"))


@pytest.mark.parametrize("section", ["root", "config"])
def test_a3_preissue_refuses_enumeration_failure(namespace, monkeypatch, section):
    parents, _, _, _ = namespace
    summary = bootstrap_run(namespace)
    assert summary["status"] == "installed_unverified"
    root = Path(summary["root_path"])
    inodes = {"root": root.stat().st_ino, "config": parents["config"].stat().st_ino}
    before = snapshot(namespace)
    real_listdir = os.listdir
    failed_scans = []

    def listdir(fd):
        if os.fstat(fd).st_ino == inodes[section]:
            failed_scans.append(section)
            raise PermissionError("private-preissue-enumeration")
        return real_listdir(fd)

    with monkeypatch.context() as patch:
        attempts = watch_a3_writes(patch)
        patch.setattr(os, "listdir", listdir)
        result = issue(namespace, summary)
    assert failed_scans == [section]
    assert result["status"] == "activation_issue_unknown"
    assert result["phase"] == "verify_installed_bootstrap"
    assert result["error_type"] == "PermissionError"
    assert result["receipt_eligible"] is False
    assert not attempts
    assert "private-preissue-enumeration" not in repr(result)
    assert snapshot(namespace) == before


def test_all_four_document_installations_rewind_and_read_the_same_rdwr_fd(namespace, monkeypatch):
    real_open, real_write, real_fsync, real_seek, real_read, real_close = (
        os.open, os.write, os.fsync, os.lseek, os.read, os.close,
    )
    active = {}
    opened = []

    def open_file(name, flags, *args, **kwargs):
        fd = real_open(name, flags, *args, **kwargs)
        if flags & os.O_CREAT:
            assert name.startswith(".ledger-")
            assert flags & os.O_ACCMODE == os.O_RDWR
            assert flags & os.O_EXCL and flags & os.O_NOFOLLOW
            assert fd not in active
            active[fd] = {"events": [], "written": b"", "read": b""}
            opened.append(active[fd])
        return fd

    def write(fd, data):
        size = real_write(fd, data)
        if fd in active:
            active[fd]["events"].append("write")
            active[fd]["written"] += bytes(data[:size])
        return size

    def fsync(fd):
        if fd in active:
            active[fd]["events"].append("fsync")
        return real_fsync(fd)

    def seek(fd, offset, how):
        if fd in active:
            assert (offset, how) == (0, os.SEEK_SET)
            active[fd]["events"].append("rewind")
        return real_seek(fd, offset, how)

    def read(fd, size):
        data = real_read(fd, size)
        if fd in active:
            active[fd]["events"].append("read")
            active[fd]["read"] += data
        return data

    def close(fd):
        if fd in active:
            active.pop(fd)["events"].append("close")
        return real_close(fd)

    for name, implementation in (("open", open_file), ("write", write), ("fsync", fsync),
                                 ("lseek", seek), ("read", read), ("close", close)):
        monkeypatch.setattr(os, name, implementation)
    summary = bootstrap_run(namespace)
    assert summary["status"] == "installed_unverified"
    assert issue(namespace, summary)["status"] == "issued"
    assert not active and len(opened) == 4
    for kind, io in zip(("record", "config", "activation", "locator"), opened, strict=True):
        assert io["events"] == ["write", "fsync", "rewind", "read", "read", "close"]
        assert io["written"] == io["read"]
        common.parse_document(kind, io["read"])


def test_bootstrap_common_and_frozen_controller_imports_do_not_reach_issuer():
    script = """
import importlib
import sys

issuer = 'scripts.resource_calibration_ledger_activation'
class Watch:
    def find_spec(self, fullname, *args):
        if fullname == issuer:
            raise AssertionError('activation module import')

sys.meta_path.insert(0, Watch())
for module in (
    'scripts.resource_calibration_ledger',
    'scripts.resource_calibration_ledger_bootstrap',
    'scripts.resource_calibration_once',
    'scripts.resource_calibration_start',
    'scripts.resource_calibration',
):
    importlib.import_module(module)
assert issuer not in sys.modules
"""
    result = subprocess.run(
        [sys.executable, "-c", script], cwd=CHECKOUT, capture_output=True, text=True, check=False,
    )
    assert result.returncode == 0, result.stderr
