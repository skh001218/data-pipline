"""A5 운영자 도구에 전달할 입력 문서를 읽기 전용으로 검증한다."""

from scripts import resource_calibration_ledger as common
from scripts import resource_calibration_ledger_loader as loader


def load_basis_attestation(path: str, expected_sha256: str) -> dict:
    """외부 SHA와 현재 uid 소유의 정확한 0600 증명 파일을 대조한다."""
    with loader._LoadAttempt() as (held, state):
        common._require_path(path)
        common._require_digest(expected_sha256)
        state.update(phase="basis_attestation_parent", reason="parent_open_or_metadata")
        parent_fd, name = common._open_path_parent(path, held, state["cleanup_error_types"])
        state.update(phase="basis_attestation", reason="file_verification_failed")
        document, _ = common._read_document_at(
            "basis_attestation", parent_fd, name, held, expected_sha=expected_sha256,
        )
        return document


def _project_basis(attestation):
    """검증한 증명에서만 독립 프로젝트 3-tuple을 꺼낸다."""
    return {name: attestation[name] for name in common._PROJECT_BINDING_FIELDS}


def _verified_inputs(attestation, context, trust_digest):
    """실제 결정 ID를 대조하고 검증한 문서와 사본 digest를 반환한다."""
    decision = context["path_decision"]
    if attestation["decision_id"] != decision["decision_id"]:
        raise ValueError("ledger_operator_decision_id_mismatch")
    return {
        "basis_attestation": attestation,
        "deployment_trust": context["deployment_trust"],
        "path_decision": decision,
        "trust_copy_sha256": trust_digest,
    }


def load_preparation_inputs(code_root: str, basis_path: str, basis_sha256: str) -> dict:
    """준비 단계는 증명 문서에 고정된 사본 SHA와 독립 기준을 적용한다."""
    attestation = load_basis_attestation(basis_path, basis_sha256)
    trust_digest = attestation["expected_trust_copy_sha256"]
    context = loader.load_preparation_context(code_root, trust_digest, _project_basis(attestation))
    return _verified_inputs(attestation, context, trust_digest)


def load_issuance_inputs(code_root: str, basis_path: str, basis_sha256: str, deployment: dict) -> dict:
    """발급 입력의 고정 사본 pin과 증명의 독립 기준을 대조한다."""
    attestation = load_basis_attestation(basis_path, basis_sha256)
    if type(deployment) is not dict:
        raise ValueError("ledger_loader_invalid_deployment")
    snapshot = deployment.copy()
    files = snapshot.get("files_sha256")
    if type(files) is not dict:
        raise ValueError("ledger_loader_missing_trust_coverage")

    # 고정 key의 값을 한 번 읽어 로더에 전달하고 검증 성공 후 같은 값을 반환한다.
    trust_key = loader._TRUST_RELATIVE
    trust_digest = files.get(trust_key)
    candidate = {"code_root": snapshot.get("code_root"), "files_sha256": {trust_key: trust_digest}}
    context = loader.load_execution_context(code_root, candidate, _project_basis(attestation))
    return _verified_inputs(attestation, context, trust_digest)
