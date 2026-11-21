"""BUDGET-M1 종료 확인의 인과 순서를 팩토리와 리터럴의 합성 수치로 검증한다.

시각, 행 수, 바이트 수는 모두 테스트 입력 또는 기대값이며 실측값이 아니다.
"""

import json
from copy import deepcopy
from hashlib import sha256

import pytest

from test_budget_time_binding import POLL_GAP_NS, SECOND_NS, add_exit_confirmation, assert_non_operating
from test_stage1_budget_candidate import FIRST, SECOND, SUMMARY, SYNTHETIC, build_report, fixture_documents


END_FIELD = "result.budget_rss.end.monotonic_ns"
WRITER_NOTICE_NS = 1_000_000_009
WRITER_END_NS = 1_000_000_010
WRITER_CHECKED_NS = 2_000_000_009
WRITER_LATE_END_NS = 2_010_000_009
WRITER_WATCH_LAST_NS = 2_020_000_009
WRITER_TRIAL_NS = 1_020_000_029
OTHER_TRIAL_NS = 220_000_000


def document_bytes(documents):
    """논리 문서를 보고 API의 파일별 UTF-8 JSON 바이트로 직렬화한다."""
    return {name: (json.dumps(value, separators=(",", ":")) + "\n").encode("utf-8")
            for name, value in documents.items()}


def confirmation_control(name, role):
    """종료 확인 뒤의 부모 출력과 일관된 trial 경과 시간을 구성한다."""
    documents = fixture_documents()
    trial = documents[name]
    watch = trial["children"][role]
    notice = add_exit_confirmation(watch)
    # 준비 역할의 관측은 다음 게이트 역할의 관측 시작 전에 끝난다.
    delay = 100_000_000 if role == "prep" else SECOND_NS
    watch["exit_transition"]["confirmation_delay_ns"] = delay
    checked = notice + delay
    watch["outputs"][-1]["monotonic_ns"] = checked + 20_000_000
    first = trial["children"][trial["completed_roles"][0]]
    last = trial["children"][trial["completed_roles"][-1]]
    span = last["outputs"][-1]["monotonic_ns"] - first["outputs"][0]["monotonic_ns"]
    trial["elapsed_ns"] = max(trial["elapsed_ns"], span + 20)
    return documents, watch, checked


def report_preserving_input(payload):
    """보고 전 입력 바이트와 지문을 비교해 문서 보존 및 비운영 표시를 확인한다."""
    before = payload.copy()
    expected_documents = {
        name: {"value": json.loads(data), "sha256": sha256(data).hexdigest()}
        for name, data in before.items()
    }
    report = build_report(payload, provenance=SYNTHETIC)
    assert payload == before
    assert report["documents"] == expected_documents
    assert report["input_provenance"] == SYNTHETIC
    assert_non_operating(report)
    return report


def trial_group(report, trial):
    """합성 trial의 행 수와 모드에 해당하는 반복 그룹을 찾는다."""
    return next(group for group in report["groups"]
                if (group["rows"], group["mode"]) == (trial["rows"], trial["mode"]))


def assert_confirmation_refusal(payload, name, role, field, observed, checked):
    """거부 사유와 시각을 대조하고 거부된 trial의 집계 제외를 확인한다."""
    report = report_preserving_input(payload)
    trial = json.loads(payload[name])
    watch = trial["children"][role]
    transition = watch["exit_transition"]
    assert report["matrix_status"] == "refused", (report["issues"], report["trial_facts"].get(name))
    assert report["issues"] == [{
        "document": name, "code": "child_timestamp_after_confirmation", "field": f"children.{role}.{field}",
        "notes": {"scope": "completed_child_exit_confirmation", "observed_ns": observed,
                  "confirmation_end_ns": checked, "exit_observed_ns": transition["monotonic_ns"],
                  "confirmation_delay_ns": transition["confirmation_delay_ns"]},
    }]
    assert report["trial_facts"].keys() == payload.keys() - {SUMMARY, name}
    group = trial_group(report, trial)
    assert group["repetitions"] == [2, 3]
    assert group["metrics"]["elapsed_ns"] == {
        "min": OTHER_TRIAL_NS, "max": OTHER_TRIAL_NS, "spread": 0,
    }
    assert report["matrix_observation_bounds"]["elapsed_ns_lower_bound"] == 26 * OTHER_TRIAL_NS


def assert_writer_control(payload):
    """리터럴 입력에서 기대한 대조군의 경과 시간, 진단값, 집계 경계를 대조한다."""
    report = report_preserving_input(payload)
    assert report["matrix_status"] == "complete", report["issues"]
    assert report["issues"] == []
    assert report["trial_facts"].keys() == payload.keys() - {SUMMARY}
    fact = report["trial_facts"][FIRST]
    assert (fact["rows"], fact["mode"], fact["repetition"]) == (50_000, "writer-only", 1)
    assert fact["fits_diagnostic_caps"] is True
    assert fact["stage_elapsed_ns"] == {"writer": 2}
    assert fact["elapsed_ns"] == WRITER_TRIAL_NS
    assert fact["elapsed_margin_ns"] == 900 * SECOND_NS - WRITER_TRIAL_NS

    # 팩토리의 첫 writer가 내는 합성 RSS 및 출력 카운터를 리터럴로 대조한다.
    peak = 16 * 1024**2
    assert fact["children"] == {"writer": {
        "wait_peak_rss_bytes": peak, "proc_vm_hwm_max_bytes": peak,
        "proc_max_minus_wait4_bytes": 0, "hwm_decrease_within_tolerance": False,
        "hwm_decrease_count": 0, "hwm_decrease_max_bytes": 0,
        "exit_confirmation_poll_max_gap_ns": POLL_GAP_NS, "safety_peak_rss_bytes": peak,
        "output_high_water_bytes": 4096, "observed_total_disk_high_water_bytes": 12_288,
    }}
    assert fact["measured_lifetime_peak_rss_bytes"] == fact["measured_phase_boundary_peak_rss_bytes"] == peak
    assert fact["trial_safety_peak_rss_bytes"] == peak
    assert fact["rss_margin_bytes"] == 256 * 1024**2 * 3 // 5 - peak
    assert fact["output_high_water_bytes"] == 4096
    assert fact["output_margin_bytes"] == 2 * 1024**3 - 4096
    assert fact["observed_total_disk_high_water_bytes"] == 12_288
    assert fact["observed_disk_margin_bytes"] == 6 * 1024**3 - 12_288
    assert fact["duckdb_actual"] is fact["memory_limit_requested_bytes"] is fact["memory_request_margin_bytes"] is None
    group = trial_group(report, json.loads(payload[FIRST]))
    assert group["repetitions"] == [1, 2, 3]
    assert group["metrics"]["elapsed_ns"] == {
        "min": OTHER_TRIAL_NS, "max": WRITER_TRIAL_NS, "spread": WRITER_TRIAL_NS - OTHER_TRIAL_NS,
    }
    assert report["matrix_observation_bounds"]["elapsed_ns_lower_bound"] == WRITER_TRIAL_NS + 26 * OTHER_TRIAL_NS
    assert report["matrix_observation_bounds"]["disk_bytes_lower_bound"] == 12_288


def assert_only_writer_end_changed(control, mutated):
    """한 JSON 수치의 한 번 치환만 직렬화 결과를 바꾸는지 확인한다."""
    old = str(WRITER_END_NS).encode("ascii")
    new = str(WRITER_LATE_END_NS).encode("ascii")
    assert control[FIRST].count(old) == 1
    assert mutated == {**control, FIRST: control[FIRST].replace(old, new, 1)}


@pytest.mark.parametrize("mutate_end", [False, True], ids=["control", "only-end-mutated"])
def test_synthetic_one_second_confirmation(mutate_end):
    """최초 종료 통지 뒤의 관측은 수용하고 확인 완료 뒤의 관측은 거부한다."""
    documents, watch, checked = confirmation_control(FIRST, "writer")
    transition = watch["exit_transition"]
    end = watch["result"]["budget_rss"]["end"]
    assert transition["monotonic_ns"] == WRITER_NOTICE_NS < end["monotonic_ns"] == WRITER_END_NS
    assert end["monotonic_ns"] < checked == WRITER_CHECKED_NS
    assert transition["confirmation_delay_ns"] == SECOND_NS
    assert transition["confirmation_poll_gaps_ns"] == [POLL_GAP_NS]
    assert checked < watch["outputs"][-1]["monotonic_ns"] == WRITER_WATCH_LAST_NS
    assert documents[FIRST]["elapsed_ns"] == WRITER_TRIAL_NS

    before = document_bytes(documents)
    if not mutate_end:
        assert_writer_control(before)
        return

    assert checked < WRITER_LATE_END_NS < WRITER_WATCH_LAST_NS
    end["monotonic_ns"] = WRITER_LATE_END_NS
    after = document_bytes(documents)
    assert_only_writer_end_changed(before, after)
    assert_confirmation_refusal(after, FIRST, "writer", END_FIELD, WRITER_LATE_END_NS, WRITER_CHECKED_NS)


def test_synthetic_input_pair_through_public_api():
    """팩토리 대조군과 끝 시각만 바꾼 합성 반례를 보고 API로 검증한다."""
    control_documents, _, _ = confirmation_control(FIRST, "writer")
    mutated_documents = deepcopy(control_documents)
    end = mutated_documents[FIRST]["children"]["writer"]["result"]["budget_rss"]["end"]
    assert end["monotonic_ns"] == WRITER_END_NS
    end["monotonic_ns"] = WRITER_LATE_END_NS

    for documents in (control_documents, mutated_documents):
        assert len(documents) == 28 and documents[SUMMARY]["completed_trials"] == 27
    control = document_bytes(control_documents)
    mutated = document_bytes(mutated_documents)
    assert {name: json.loads(data) for name, data in control.items()} == control_documents
    assert {name: json.loads(data) for name, data in mutated.items()} == mutated_documents
    assert_only_writer_end_changed(control, mutated)
    assert_writer_control(control)
    assert_confirmation_refusal(mutated, FIRST, "writer", END_FIELD, WRITER_LATE_END_NS, WRITER_CHECKED_NS)


@pytest.mark.parametrize(("name", "role", "phase"), [
    (FIRST, "writer", "writer_end"), (SECOND, "prep", "writer_end"),
    (SECOND, "gate", "gate_end"), ("m-50000-r1-c.json", "combined", "gate_end"),
], ids=["writer", "prep", "gate", "combined"])
@pytest.mark.parametrize("offset", [0, 1], ids=["at-confirmation", "after-confirmation"])
def test_role_phase_and_budget_end_order(name, role, phase, offset):
    """역할별 마지막 단계와 예산 끝에 확인 완료의 포함 경계를 적용한다."""
    documents, watch, checked = confirmation_control(name, role)
    trial = documents[name]
    result = watch["result"]
    observed = checked + offset
    assert watch["exit_transition"]["monotonic_ns"] < checked <= observed < watch["outputs"][-1]["monotonic_ns"]
    # 마지막 단계와 예산 끝을 맞추고 측정 역할의 단계 요약과 소요 시간도 갱신한다.
    result["phases"][phase]["monotonic_ns"] = observed
    result["budget_rss"]["end"]["monotonic_ns"] = observed
    if role == trial["measured_role"]:
        trial["measured_phases"] = deepcopy(result["phases"])
        stage = phase.removesuffix("_end")
        trial["stage_elapsed_ns"][stage] = observed - result["phases"][f"{stage}_start"]["monotonic_ns"]
    if offset:
        assert_confirmation_refusal(document_bytes(documents), name, role,
                                     f"result.phases.{phase}.monotonic_ns", observed, checked)
    else:
        report = report_preserving_input(document_bytes(documents))
        assert report["matrix_status"] == "complete", report["issues"]
        assert report["issues"] == []
        fact = report["trial_facts"][name]
        assert fact["fits_diagnostic_caps"] is True
        assert fact["stage_elapsed_ns"] == trial["stage_elapsed_ns"]
        assert fact["elapsed_ns"] == trial["elapsed_ns"]
        assert fact["children"][role]["exit_confirmation_poll_max_gap_ns"] == POLL_GAP_NS


def test_budget_start_after_confirmation_reports_start_before_phases():
    """자체 관측을 같은 간격으로 이동하면 예산 시작의 위반을 먼저 보고한다."""
    documents, watch, checked = confirmation_control(FIRST, "writer")
    result = watch["result"]
    start = result["budget_rss"]["start"]
    offset = checked + 1 - start["monotonic_ns"]
    for sample in (start, *result["phases"].values(), result["budget_rss"]["end"]):
        sample["monotonic_ns"] += offset
    documents[FIRST]["measured_phases"] = deepcopy(result["phases"])
    assert_confirmation_refusal(document_bytes(documents), FIRST, "writer",
                                 "result.budget_rss.start.monotonic_ns", checked + 1, checked)


def test_missing_exit_record_uses_parent_watch():
    """종료 기록이 없는 기존 형식은 부모 감시 범위 안의 예산 끝을 수용한다."""
    documents, watch, checked = confirmation_control(FIRST, "writer")
    del watch["exit_transition"]
    observed = checked + 10_000_000
    assert checked < observed < watch["outputs"][-1]["monotonic_ns"]
    watch["result"]["budget_rss"]["end"]["monotonic_ns"] = observed
    report = report_preserving_input(document_bytes(documents))
    assert report["matrix_status"] == "complete", report["issues"]
    assert report["issues"] == []
    fact = report["trial_facts"][FIRST]
    assert fact["children"]["writer"]["exit_confirmation_poll_max_gap_ns"] is None
    assert fact["fits_diagnostic_caps"] is True
    assert fact["elapsed_ns"] == WRITER_TRIAL_NS
    assert report["matrix_observation_bounds"]["elapsed_ns_lower_bound"] == WRITER_TRIAL_NS + 26 * OTHER_TRIAL_NS
