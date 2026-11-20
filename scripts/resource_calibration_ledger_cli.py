"""검증된 운영자 launcher 입력을 ledger 작업에 연결한다."""

from datetime import datetime, timezone

from scripts import resource_calibration_ledger as common
from scripts import resource_calibration_ledger_activation as activation_api
from scripts import resource_calibration_ledger_bootstrap as bootstrap_api
from scripts import resource_calibration_ledger_loader as loader
from scripts import resource_calibration_ledger_operator as operator


def bootstrap_command(code_root, basis_path, basis_sha256, tool):
    """독립 증명으로 고정한 경로에 bootstrap을 설치하고 B5 결과를 전달한다."""
    verified = operator.load_preparation_inputs(code_root, basis_path, basis_sha256)
    decision = verified["path_decision"]
    protected_sets = {name: decision[name] for name in common._PROTECTION_GROUPS}
    request = {
        "root_path": decision["root_path"],
        "config_path": decision["config_path"],
        "path_decision_id": decision["decision_id"],
        "created_at_utc": datetime.now(timezone.utc).isoformat().removesuffix("+00:00") + "Z",
        # launcher가 검증한 provenance를 기록한다. 현재 uid는 B5가 직접 기록한다.
        "tool": tool,
    }
    return bootstrap_api.bootstrap(request, protected_sets=protected_sets, code_root=code_root)


def _prepare_activation_inputs(code_root, basis_path, basis_sha256, verified_install_path,
                               verified_install_sha256, activation_decision_id):
    """A5 결정과 독립 요약을 결속해 발급자에게 넘길 기대값을 준비한다."""
    decision = operator.load_preparation_inputs(code_root, basis_path, basis_sha256)["path_decision"]
    with loader._LoadAttempt() as (held, state):
        common._require_path(verified_install_path)
        common._require_digest(verified_install_sha256)
        common._require_activation_decision_id(activation_decision_id)
        state.update(phase="verified_install_parent", reason="parent_open_or_metadata")
        parent, name = common._open_path_parent(verified_install_path, held, state["cleanup_error_types"])
        state.update(phase="verified_install", reason="file_verification_failed")
        verified, _ = common._read_document_at(
            "verified_install", parent, name, held, expected_sha=verified_install_sha256,
        )
        state.update(phase="verified_install_binding", reason="decision_mismatch")
        if any(verified[field] != decision[field] for field in ("root_path", "config_path")) or (
            verified["path_decision_id"] != decision["decision_id"]
        ):
            raise ValueError("ledger_verified_install_path_decision_mismatch")
        if verified["activation_decision_id"] != activation_decision_id:
            raise ValueError("ledger_verified_install_decision_id_mismatch")

    # B5에 필요한 태그와 설치 기대값은 독립 요약에서 준비한다.
    summary = {field: verified[field] for field in (
        "root_path", "config_path", "root_dev", "root_ino",
        "config_sha256", "record_sha256", "path_decision_id",
        "tool_sha256", "tool_git_commit",
    )}
    summary["status"] = "installed_unverified"
    request = {
        "decision_id": verified["activation_decision_id"],
        "activation_path": decision["activation_path"],
        "locator_path": decision["locator_path"],
    }
    protected_sets = {field: decision[field] for field in common._PROTECTION_GROUPS}
    return summary, request, protected_sets


def activation_command(code_root, basis_path, basis_sha256, verified_install_path,
                       verified_install_sha256, activation_decision_id):
    """독립 요약의 두 tool 기대값을 포함해 B5에서 활성화 근거와 locator를 발급한다."""
    summary, request, protected_sets = _prepare_activation_inputs(
        code_root, basis_path, basis_sha256, verified_install_path,
        verified_install_sha256, activation_decision_id,
    )
    request["verified_at_utc"] = datetime.now(timezone.utc).isoformat().removesuffix("+00:00") + "Z"
    return activation_api.issue_activation(summary, request, protected_sets=protected_sets, code_root=code_root)
