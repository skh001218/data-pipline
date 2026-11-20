"""Veri가 승인한 common31과 controller의 고정 pin 연결을 합성 실행으로 확인한다."""

import errno
from hashlib import sha256
import json
import os

import pytest

# 독립 시험 파일에서도 원본 entry_packet의 fixture 의존성을 pytest에 등록한다.
from test_resource_calibration_once import (
    call_synthetic_execute,
    configured,
    evidence,
    read_metadata,
    receipt_format_fixture,
    unconfigured_execution_runtime,
)
from test_resource_calibration_trusted_entry_contract import (
    COMMON_FILE,
    _execute_with_synthetic_launcher,
    _observe_public_execute,
    _pin_synthetic_receipt,
    _refused_execute,
    entry_packet,
)


_APPROVED_COMMON = "31c0350e9c2d257a1274165ef10d24272db6de04697578e01f712246f37786ba"
_OLD_COMMON = "831c9a230338d2c6ff16ea22945382fc1108340ba0e5a5a45fbbc27e7eef94dc"
_PRIVATE = "synthetic-common31-private-sentinel"


def _refuse_before_claim(runtime, case, monkeypatch, capsys, reason):
    """정상 검증은 유지하고 부작용 진입만 실패 감시 대상으로 둔다."""
    def forbidden(*args, **kwargs):
        """거부해야 하는 실행이 쓰기나 workload에 닿으면 시험을 실패시킨다."""
        pytest.fail("helper 검증 오류가 claim 또는 workload에 도달했습니다")

    with monkeypatch.context() as patch:
        for name in ("acquire_marker", "_write_new_record", "observe_resources", "launch_startup"):
            patch.setattr(runtime, name, forbidden)
        with _observe_public_execute(runtime, case["deployment"]) as observed:
            report = _refused_execute(runtime, case, capsys)
    assert report == {"error_type": "_ControllerError", "phase": "preflight", "reason": reason}
    assert not observed["slot_contexts"] and not observed["v4_reads"]
    assert not observed["helper_modules"] and not observed["helper_entries"]
    assert all(context is None for context in observed["deployment_contexts"])
    assert runtime._PROJECT_TRUSTED_CONTEXT is None


def test_approved_common_literal_reaches_verified_helper_and_synthetic_claim(entry_packet, monkeypatch, capsys):
    """독립 승인 pin, 실제 배포 바이트와 실행한 helper의 동일성을 대조한다."""
    runtime, case, _, _ = entry_packet
    path = case["deployment"] / COMMON_FILE
    assert runtime._APPROVED_LEDGER_SHA256[COMMON_FILE] == _APPROVED_COMMON
    assert sha256(path.read_bytes()).hexdigest() == _APPROVED_COMMON
    helpers = _execute_with_synthetic_launcher(runtime, case, monkeypatch, capsys)
    assert (COMMON_FILE, str(path), _APPROVED_COMMON) in helpers


@pytest.mark.parametrize("fault", ["old_declaration", "fd_bytes", "changed_bytes_and_declaration"])
def test_common31_approval_refuses_pin_and_fd_mismatches(entry_packet, monkeypatch, capsys, fault):
    """예전 선언, 원래 pin 아래 바이트 변경 및 함께 재고정한 변조를 각각 거부한다."""
    runtime, case, _, _ = entry_packet
    receipt = read_metadata(case["receipt"])
    declared = receipt["deployment"]["files_sha256"]
    path = case["deployment"] / COMMON_FILE
    if fault == "old_declaration":
        declared[COMMON_FILE] = _OLD_COMMON
    else:
        changed = path.read_bytes() + f"\n# {_PRIVATE}\n".encode()
        path.write_bytes(changed)
        if fault == "changed_bytes_and_declaration":
            declared[COMMON_FILE] = sha256(changed).hexdigest()
    _pin_synthetic_receipt(case, receipt)
    _refuse_before_claim(runtime, case, monkeypatch, capsys, "deployment_hash_mismatch")


def test_each_required_deployment_file_remains_mandatory(entry_packet, monkeypatch, capsys):
    """합성 배포의 각 필수 파일은 디스크에 있어도 영수증에서 빠지면 거부한다."""
    runtime, case, _, _ = entry_packet
    original = read_metadata(case["receipt"])
    files = original["deployment"]["files_sha256"]
    required = runtime._REQUIRED_DEPLOYMENT
    assert required <= files.keys() and COMMON_FILE in required
    for missing in sorted(required):
        assert (case["deployment"] / missing).is_file()
        receipt = {**original, "deployment": {**original["deployment"],
                   "files_sha256": {name: digest for name, digest in files.items() if name != missing}}}
        _pin_synthetic_receipt(case, receipt)
        _refuse_before_claim(runtime, case, monkeypatch, capsys, "deployment_coverage_mismatch")


def test_common31_fd_close_fault_keeps_primary_hash_failure(entry_packet, monkeypatch, capsys):
    """실제 common FD의 종료 오류가 최초 SHA 오류나 비밀 문자열을 공개하지 않게 한다."""
    runtime, case, _, _ = entry_packet
    helper = case["deployment"] / COMMON_FILE
    helper.write_bytes(helper.read_bytes() + f"\n# {_PRIVATE}\n".encode())
    identity = helper.stat()
    closed, real_close = [], os.close

    def close(fd):
        """대상 FD 하나만 실제 종료 뒤 합성 EIO를 반환한다."""
        selected = os.path.samestat(os.fstat(fd), identity)
        real_close(fd)
        if selected:
            closed.append(fd)
            raise OSError(errno.EIO, _PRIVATE)

    with monkeypatch.context() as patch:
        patch.setattr(os, "close", close)
        assert call_synthetic_execute(runtime, case) == 1
    output = capsys.readouterr()
    assert not output.out and _PRIVATE not in output.err
    assert json.loads(output.err) == {"error_type": "_ControllerError", "phase": "preflight",
                                     "reason": "deployment_hash_mismatch"}
    assert len(closed) == 1 and runtime._PROJECT_TRUSTED_CONTEXT is None
    assert not any(case[name].exists() for name in ("new_marker", "result", "diag"))
