"""독립 검증 후 활성화 근거와 locator를 한 번 발급한다."""

from copy import deepcopy
from hashlib import sha256

from scripts import resource_calibration_ledger as common
from scripts.resource_calibration_ledger_bootstrap import (
    _Installation,
    _require_absent,
    _validate_paths,
)


def issue_activation(verified_bootstrap_summary, request, *, protected_sets, code_root):
    """발급 I/O와 검증 fd의 종료가 모두 성공한 경우에만 issued를 반환한다."""
    work = _Installation("activation", "locator")
    error = None
    try:
        summary = deepcopy(verified_bootstrap_summary)
        request = deepcopy(request)
        protected_sets = deepcopy(protected_sets)
        if summary["status"] != "installed_unverified":
            raise ValueError("ledger_bootstrap_summary_not_installed")
        root = summary["root_path"]
        config = summary["config_path"]
        activation = request["activation_path"]
        locator = request["locator_path"]
        _validate_paths((root, config, activation, locator), protected_sets, code_root)
        activation_bytes = common.encode_document("activation", {
            "schema": "elp-calibration-ledger-activation/v1",
            "decision_id": request["decision_id"], "path_decision_id": summary["path_decision_id"],
            "config_path": config, "config_sha256": summary["config_sha256"],
            "record_sha256": summary["record_sha256"], "root_path": root,
            "root_dev": summary["root_dev"], "root_ino": summary["root_ino"],
            "verified_at_utc": request["verified_at_utc"],
        })
        activation_sha = sha256(activation_bytes).hexdigest()
        locator_bytes = common.encode_document("locator", {
            "schema": "elp-calibration-ledger-locator/v1",
            "activation_path": activation, "activation_sha256": activation_sha,
        })
        context = {
            "root_path": root, "config_path": config, "path_decision_id": summary["path_decision_id"],
            "protected_sets": protected_sets, "code_root": code_root,
            "expected_record_sha256": summary["record_sha256"],
            "expected_config_sha256": summary["config_sha256"],
            "expected_root_dev": summary["root_dev"], "expected_root_ino": summary["root_ino"],
        }
        work.phase = "open_parents"
        with common.open_parent_pair(activation, locator) as pair:
            work.phase = "retain_observation_fds"
            work.remember_pair(pair)
            work.phase = "check_activation_absent"
            _require_absent(pair["root_parent_fd"], pair["root_name"])
            work.phase = "check_locator_absent"
            _require_absent(pair["config_parent_fd"], pair["config_name"])
            work.phase = "verify_installed_bootstrap"
            with common.verify_installed_bootstrap(context):
                with work.creation_mask():
                    # 원형은 해당 부모의 fsync와 임시 fd close까지 수행한다.
                    work.install("activation", pair["root_parent_fd"], activation_bytes)
                    installed = work.install("locator", pair["config_parent_fd"], locator_bytes)
                work.phase = "close_bootstrap_verification"
            work.phase = "close_parents"
        result = {
            "status": "issued", "receipt_eligible": True,
            "activation_path": activation, "activation_sha256": activation_sha,
            "locator_path": locator, "locator_sha256": installed["sha256"],
            "decision_id": request["decision_id"], "path_decision_id": summary["path_decision_id"],
        }
    except BaseException as caught:
        error = caught
    failure = work.finish(error)
    if failure is not None:
        return {"status": "activation_issue_unknown", "receipt_eligible": False, **failure}
    return result
