"""활성화 근거와 locator의 독립 발급 경계를 시험한다."""

import os
from pathlib import Path

import pytest

from test_resource_calibration_ledger_bootstrap import bootstrap_run, entrypoint, namespace


def issue(namespace, summary):
    _, _, request, context = namespace
    return entrypoint("activation", "issue_activation")(summary, request, **context)


def test_issue_rejects_unverified_summary_without_writes(namespace):
    _, _, request, _ = namespace
    result = issue(namespace, {"status": "failed_before_install"})
    assert result["status"] == "activation_issue_unknown"
    assert result["receipt_eligible"] is False
    assert not any(Path(request[key]).exists() for key in ("activation_path", "locator_path"))


def test_issue_installs_documents_only_after_independent_verification(namespace):
    _, _, request, _ = namespace
    result = issue(namespace, bootstrap_run(namespace))
    assert result["status"] == "issued"
    assert result["receipt_eligible"] is True
    for key in ("activation_path", "locator_path"):
        assert Path(request[key]).stat().st_mode & 0o777 == 0o600


def test_independent_verifier_checks_pinned_digest_before_any_write(namespace):
    _, _, request, _ = namespace
    summary = bootstrap_run(namespace)
    assert summary["status"] == "installed_unverified"
    summary["record_sha256"] = "f" * 64
    result = issue(namespace, summary)
    assert result["phase"] == "verify_installed_bootstrap"
    assert result["receipt_eligible"] is False
    assert all(not Path(request[key]).exists() for key in ("activation_path", "locator_path"))


@pytest.mark.parametrize("where", ["root", "config"])
def test_issuer_rejects_bootstrap_temporary_residue(namespace, where):
    parents, _, _, _ = namespace
    summary = bootstrap_run(namespace)
    assert summary["status"] == "installed_unverified"
    parent = Path(summary["root_path"]) if where == "root" else parents["config"]
    residue = parent / (".ledger-" + "1" * 32 + ".tmp")
    residue.touch(mode=0o600)
    result = issue(namespace, summary)
    assert result["status"] == "activation_issue_unknown"
    assert result["phase"] == "verify_installed_bootstrap"
    assert result["receipt_eligible"] is False
    assert residue.exists()
    assert not list(parents["activation"].iterdir())
    assert not list(parents["locator"].iterdir())


def test_issuer_fsyncs_both_directories_in_order(namespace, monkeypatch):
    parents, _, request, _ = namespace
    summary = bootstrap_run(namespace)
    inodes = {parents[key].stat().st_ino: key for key in ("activation", "locator")}
    targets = {Path(request[f"{key}_path"]).name: key for key in ("activation", "locator")}
    real_link, real_fsync = os.link, os.fsync
    steps = []

    def link(source, destination, **kwargs):
        result = real_link(source, destination, **kwargs)
        steps.append((targets[destination], "link"))
        return result

    def fsync(fd):
        result = real_fsync(fd)
        key = inodes.get(os.fstat(fd).st_ino)
        if key:
            steps.append((key, "fsync"))
        return result

    monkeypatch.setattr(os, "link", link)
    monkeypatch.setattr(os, "fsync", fsync)
    assert issue(namespace, summary)["status"] == "issued"
    assert steps == [("activation", "link"), ("activation", "fsync"),
                     ("locator", "link"), ("locator", "fsync")]


@pytest.mark.parametrize(("fault", "expected"), [
    ("activation.write_temp", ("absent", "present", "absent", "absent")),
    ("activation.link_target", ("absent", "present", "absent", "absent")),
    ("activation.verify_target", ("present", "present", "absent", "absent")),
    ("activation.unlink_temp", ("present", "present", "absent", "absent")),
    ("activation.fsync_parent", ("present", "absent", "absent", "absent")),
    ("activation.close_temp", ("present", "absent", "absent", "absent")),
    ("locator.fsync_parent", ("present", "absent", "present", "absent")),
    ("close_parents", ("present", "absent", "present", "absent")),
    ("close_observation_fds", ("present", "absent", "present", "absent")),
])
def test_issuance_failures_keep_artifacts_and_receipt_ineligible(namespace, monkeypatch, fault, expected):
    parents, _, request, _ = namespace
    summary = bootstrap_run(namespace)
    inode = {parents[key].stat().st_ino: key for key in ("activation", "locator")}
    targets = {Path(request[f"{key}_path"]).name: key for key in ("activation", "locator")}
    keys = ("activation", "activation_tmp", "locator", "locator_tmp")
    real_write, real_stat, real_fsync = os.write, os.stat, os.fsync
    real_link, real_unlink, real_close, real_dup = os.link, os.unlink, os.close, os.dup
    observer_fds = set()
    activation_temp = None
    failures = []
    links = []

    def interrupt(phase):
        if phase == fault:
            failures.append(phase)
            raise RuntimeError("private-issuance-detail")

    def write(fd, data):
        nonlocal activation_temp
        if b"elp-calibration-ledger-activation/v1" in bytes(data):
            activation_temp = fd
            interrupt("activation.write_temp")
        return real_write(fd, data)

    def link(source, target, **kwargs):
        key = targets[target]
        links.append(key)
        interrupt(f"{key}.link_target")
        return real_link(source, target, **kwargs)

    def query(path, *args, **kwargs):
        info = real_stat(path, *args, **kwargs)
        if path in targets and not failures:
            interrupt(f"{targets[path]}.verify_target")
        return info

    def unlink(path, *, dir_fd=None):
        if dir_fd is not None and os.fstat(dir_fd).st_ino in inode:
            interrupt(f"{inode[os.fstat(dir_fd).st_ino]}.unlink_temp")
        return real_unlink(path, dir_fd=dir_fd)

    def fsync(fd):
        key = inode.get(os.fstat(fd).st_ino)
        if key:
            interrupt(f"{key}.fsync_parent")
        return real_fsync(fd)

    def dup(fd):
        result = real_dup(fd)
        observer_fds.add(result)
        return result

    def close(fd):
        key = inode.get(os.fstat(fd).st_ino)
        real_close(fd)
        if fd == activation_temp and not failures:
            interrupt("activation.close_temp")
        if key == "locator" and not failures:
            interrupt("close_observation_fds" if fd in observer_fds else "close_parents")

    for name, implementation in (("write", write), ("stat", query), ("link", link), ("unlink", unlink),
                                 ("fsync", fsync), ("dup", dup), ("close", close)):
        monkeypatch.setattr(os, name, implementation)
    result = issue(namespace, summary)
    assert failures == [fault]
    assert result["status"] == "activation_issue_unknown"
    assert result["phase"] == fault
    assert result["error_type"] == "RuntimeError"
    assert result["receipt_eligible"] is False
    assert tuple(result["states"][key]["state"] for key in keys) == expected
    assert "private-issuance-detail" not in repr(result)
    assert links == ([] if fault == "activation.write_temp" else
                     ["activation"] if fault.startswith("activation.") else ["activation", "locator"])
    for key in ("activation", "locator"):
        assert len(list(parents[key].iterdir())) == sum(
            result["states"][item]["state"] == "present" for item in (key, f"{key}_tmp")
        )


def test_issuer_rejects_preexisting_locator_before_writing_activation(namespace):
    parents, _, request, _ = namespace
    summary = bootstrap_run(namespace)
    locator = Path(request["locator_path"])
    locator.write_bytes(b"existing")
    result = issue(namespace, summary)
    assert result["receipt_eligible"] is False
    assert result["states"]["locator"]["state"] == "present"
    assert locator.read_bytes() == b"existing"
    assert not list(parents["activation"].iterdir())


def test_issuer_refuses_second_issue(namespace):
    summary = bootstrap_run(namespace)
    first = issue(namespace, summary)
    assert first["status"] == "issued"
    original = (Path(first["activation_path"]).read_bytes(), Path(first["locator_path"]).read_bytes())
    result = issue(namespace, summary)
    assert result["receipt_eligible"] is False
    assert result["states"]["locator"]["state"] == "present"
    assert original == (Path(first["activation_path"]).read_bytes(), Path(first["locator_path"]).read_bytes())


def test_issuance_uses_both_original_parents_after_replacement(namespace, monkeypatch):
    parents, _, request, _ = namespace
    summary = bootstrap_run(namespace)
    real_open = os.open
    moved = {key: parents[key].with_suffix(".held") for key in ("activation", "locator")}
    replaced = []

    def open_temp(path, flags, *args, **kwargs):
        if flags & os.O_CREAT and not replaced:
            for key, holding in moved.items():
                parents[key].rename(holding)
                parents[key].mkdir(mode=0o700)
                replaced.append(key)
        return real_open(path, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", open_temp)
    assert issue(namespace, summary)["status"] == "issued"
    assert replaced == ["activation", "locator"]
    for key, holding in moved.items():
        assert not list(parents[key].iterdir())
        assert (holding / Path(request[f"{key}_path"]).name).is_file()


def test_issuer_blocks_overlapping_and_protected_targets(namespace):
    parents, _, request, context = namespace
    summary = bootstrap_run(namespace)
    for invalid_path in (summary["root_path"] + "/activation.json", str(Path(context["code_root"]) / "pin")):
        request["activation_path"] = invalid_path
        result = issue(namespace, summary)
        assert result["phase"] == "validate_request"
        assert result["receipt_eligible"] is False
    assert not list(parents["activation"].iterdir())
    assert not list(parents["locator"].iterdir())


def test_readonly_bootstrap_verification_close_failure_blocks_issued_result(namespace, monkeypatch):
    summary = bootstrap_run(namespace)
    record_inode = Path(summary["record_path"]).stat().st_ino
    real_close = os.close
    failures = []

    def close(fd):
        inode = os.fstat(fd).st_ino
        real_close(fd)
        if inode == record_inode:
            failures.append(inode)
            raise OSError("synthetic-record-close")

    monkeypatch.setattr(os, "close", close)
    result = issue(namespace, summary)
    assert failures == [record_inode]
    assert result["phase"] == "close_bootstrap_verification"
    assert result["status"] == "activation_issue_unknown"
    assert result["cleanup_error_types"] == ["OSError"]
    assert result["receipt_eligible"] is False
    for key in ("activation", "locator"):
        assert result["states"][key]["state"] == "present"
