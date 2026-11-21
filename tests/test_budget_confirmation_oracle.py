"""합성 입력으로 기록된 종료 확인과 child 자체 관측의 순서를 검산한다.

모든 시험 수치는 기존 합성 픽스처나 명시한 시험 리터럴에서 가져온다.
실측값이나 운영 선택을 사용하지 않는다.
"""

import json
from copy import deepcopy
from hashlib import sha256

import pytest

from test_stage1_budget_candidate import FIRST, SECOND, SUMMARY, SYNTHETIC, fixture_documents


# 최초 관측과 완료 확인을 구분할 수 있도록 합성 시각을 고정한다.
PARENT_FIRST_NS = 1_000_000_000
NOTICE_NS = 1_000_000_009
CONFIRMATION_DELAY_NS = 1_000_000_000
CHECKED_NS = 2_000_000_009
PARENT_LAST_NS = 2_020_000_009
WATCH_SPAN_NS = 1_020_000_009
ELAPSED_NS = 1_020_000_029
ORIGINAL_END_NS = 1_000_000_010
LATE_END_NS = 2_010_000_009
END_FIELD = "children.writer.result.budget_rss.end.monotonic_ns"


def record_confirmation(watch, notice, delay):
    """합성 종료 관측과 C1 확인 폴링 기록을 채운다."""
    gap = 75_000_000
    watch["exit_transition"] = {
        "monotonic_ns": notice,
        "status": {"name_present": True, "state": "Z", "pid": watch["pid"]},
        "confirmation_delay_ns": delay,
        "wait_peak_rss_bytes": watch["wait_peak_rss_bytes"],
        "confirmation_poll_started_ns": [notice, notice + gap],
        "confirmation_poll_gaps_ns": [gap],
        "confirmation_poll_max_gap_ns": gap,
        "confirmation_poll_over_50ms_count": 1,
    }


def writer_pair():
    """합성 대조군에서 child 종료 시각 한 필드만 바꿔 반례를 만든다."""
    control = fixture_documents()
    trial = control[FIRST]
    watch = trial["children"]["writer"]
    assert watch["samples"][-1]["monotonic_ns"] + 1 == NOTICE_NS
    record_confirmation(watch, NOTICE_NS, CONFIRMATION_DELAY_NS)
    watch["outputs"][-1]["monotonic_ns"] = PARENT_LAST_NS
    trial["elapsed_ns"] = ELAPSED_NS
    assert watch["result"]["budget_rss"]["end"]["monotonic_ns"] == ORIGINAL_END_NS

    late = deepcopy(control)
    late[FIRST]["children"]["writer"]["result"]["budget_rss"]["end"]["monotonic_ns"] = LATE_END_NS
    return control, late


def document_bytes(documents):
    """합성 문서를 공개 보고 API에 전달할 JSON 바이트로 직렬화한다."""
    return {name: (json.dumps(value, separators=(",", ":")) + "\n").encode()
            for name, value in documents.items()}


def check_public_report(documents):
    """공개 API의 반환 자료와 입력 바이트 보존을 확인한다."""
    from ingest.stage1_budget_candidate import build_report

    payload = document_bytes(documents)
    before = payload.copy()
    report = build_report(payload, provenance=SYNTHETIC)
    assert payload == before == document_bytes(documents)
    assert {name: item["value"] for name, item in report["documents"].items()} == documents
    assert {name: item["sha256"] for name, item in report["documents"].items()} == {
        name: sha256(data).hexdigest() for name, data in before.items()
    }
    assert report["actual_measurements"] is None
    assert report["operating_candidate"] == {
        "status": "pending_policy",
        "batch_rows": None,
        "memory_limit_bytes": None,
        "output_limit_bytes": None,
    }
    return report


def test_synthetic_pair_origin_and_single_field_serialization():
    """합성 입력의 출처, 관측 경계, 단일 필드 변경을 검증한다."""
    control, late = writer_pair()
    fixture = fixture_documents()
    for documents in (control, late):
        assert documents.keys() == fixture.keys()
        assert len(documents) == 28  # 합성 trial 메타데이터 27건과 요약 1건이다.
        assert {name: json.loads(payload) for name, payload in document_bytes(documents).items()} == documents

    # 대조군을 만드는 조정 세 곳을 되돌리면 기존 팩터리와 바이트가 일치한다.
    restored_fixture = deepcopy(control)
    restored_writer = restored_fixture[FIRST]["children"]["writer"]
    del restored_writer["exit_transition"]
    fixture_writer = fixture[FIRST]["children"]["writer"]
    restored_writer["outputs"][-1]["monotonic_ns"] = fixture_writer["outputs"][-1]["monotonic_ns"]
    restored_fixture[FIRST]["elapsed_ns"] = fixture[FIRST]["elapsed_ns"]
    control_bytes = document_bytes(control)
    assert document_bytes(restored_fixture) == document_bytes(fixture)

    trial = control[FIRST]
    watch = trial["children"]["writer"]
    transition = watch["exit_transition"]
    assert transition["monotonic_ns"] == NOTICE_NS
    assert transition["confirmation_delay_ns"] == CONFIRMATION_DELAY_NS
    assert NOTICE_NS + CONFIRMATION_DELAY_NS == CHECKED_NS
    assert watch["outputs"][0]["monotonic_ns"] == PARENT_FIRST_NS
    assert watch["outputs"][0]["trial_bytes"] == 0
    assert watch["outputs"][-1]["monotonic_ns"] == PARENT_LAST_NS
    assert PARENT_LAST_NS - PARENT_FIRST_NS == WATCH_SPAN_NS < ELAPSED_NS
    assert trial["elapsed_ns"] == ELAPSED_NS
    assert NOTICE_NS < ORIGINAL_END_NS < CHECKED_NS < LATE_END_NS < PARENT_LAST_NS

    late_bytes = document_bytes(late)
    assert {name for name in control_bytes if control_bytes[name] != late_bytes[name]} == {FIRST}
    # 거부 입력의 지정 경로를 되돌려 전체 직렬화 결과를 비교한다.
    late_field = late[FIRST]
    control_field = trial
    field_parts = END_FIELD.split(".")
    for segment in field_parts[:-1]:
        late_field = late_field[segment]
        control_field = control_field[segment]
    assert control_field[field_parts[-1]] == ORIGINAL_END_NS
    assert late_field[field_parts[-1]] == LATE_END_NS
    late_field[field_parts[-1]] = ORIGINAL_END_NS
    assert document_bytes(late) == control_bytes


@pytest.mark.parametrize("label, accepted", [("control", True), ("after-confirmation", False)])
def test_public_api_with_synthetic_writer_pair(label, accepted):
    """공개 API가 확인 시각을 기준으로 합성 대조군과 반례를 구분하는지 확인한다."""
    control, late = writer_pair()
    documents = {"control": control, "after-confirmation": late}[label]
    report = check_public_report(documents)
    if accepted:
        assert report["matrix_status"] == "complete", report["issues"]
        assert report["issues"] == []
        assert report["trial_facts"][FIRST]["fits_diagnostic_caps"] is True
        assert report["trial_facts"][FIRST]["elapsed_ns"] == ELAPSED_NS
    else:
        assert report["matrix_status"] == "refused", {
            "matrix_status": report["matrix_status"],
            "issues": report["issues"],
            "fits": report["trial_facts"].get(FIRST, {}).get("fits_diagnostic_caps"),
        }
        assert FIRST not in report["trial_facts"]
        assert len(report["trial_facts"]) == 26
        assert report["issues"] == [{
            "code": "child_timestamp_after_confirmation",
            "document": FIRST,
            "field": END_FIELD,
            "notes": {
                "scope": "completed_child_exit_confirmation",
                "observed_ns": LATE_END_NS,
                "confirmation_end_ns": CHECKED_NS,
                "exit_observed_ns": NOTICE_NS,
                "confirmation_delay_ns": CONFIRMATION_DELAY_NS,
            },
        }]
        writer_group = next(group for group in report["groups"]
                            if (group["rows"], group["mode"]) == (50_000, "writer-only"))
        assert writer_group["repetitions"] == [2, 3]


@pytest.mark.parametrize("end_ns", [ORIGINAL_END_NS, CHECKED_NS], ids=["after-notice", "at-checked"])
def test_public_api_accepts_control_with_later_parent_output(end_ns):
    control, _ = writer_pair()
    watch = control[FIRST]["children"]["writer"]
    watch["result"]["budget_rss"]["end"]["monotonic_ns"] = end_ns
    assert end_ns <= CHECKED_NS < watch["outputs"][-1]["monotonic_ns"]
    report = check_public_report(control)
    assert report["matrix_status"] == "complete", report["issues"]
    assert report["issues"] == []
    assert len(report["trial_facts"]) == 27
    assert report["trial_facts"][FIRST]["fits_diagnostic_caps"] is True
    assert report["trial_facts"][FIRST]["elapsed_ns"] == ELAPSED_NS


def test_public_api_preserves_no_confirmation_watch_check():
    documents = fixture_documents()
    watch = documents[FIRST]["children"]["writer"]
    parent_last = watch["outputs"][-1]["monotonic_ns"]
    end = watch["result"]["budget_rss"]["end"]
    end["monotonic_ns"] = parent_last
    control = check_public_report(documents)
    assert control["matrix_status"] == "complete", control["issues"]
    assert "exit_transition" not in control["documents"][FIRST]["value"]["children"]["writer"]

    end["monotonic_ns"] = parent_last + 1
    report = check_public_report(documents)
    assert report["matrix_status"] == "refused"
    assert [(issue["code"], issue["field"]) for issue in report["issues"]] == [
        ("child_timestamp_outside_watch", END_FIELD),
    ]


def test_public_api_accepts_later_parent_observations_across_roles():
    documents = fixture_documents()
    prep, gate = (documents[SECOND]["children"][role] for role in ("prep", "gate"))
    notice = prep["samples"][-1]["monotonic_ns"] + 1
    record_confirmation(prep, notice, 100_000_000)
    checked = notice + 100_000_000
    prep["outputs"][-1]["monotonic_ns"] = checked + 20
    assert checked < prep["outputs"][-1]["monotonic_ns"] < gate["samples"][0]["monotonic_ns"]
    report = check_public_report(documents)
    assert report["matrix_status"] == "complete", report["issues"]
    assert report["issues"] == []
    assert report["trial_facts"][SECOND]["fits_diagnostic_caps"] is True


def test_oracle_classifies_synthetic_pair_from_raw_timestamps():
    from verification.budget_confirmation_oracle import confirmation_causality

    control, late = writer_pair()
    for documents, status, violations in (
        (control, "valid", []),
        (late, "invalid", [{"field": END_FIELD, "observed_ns": LATE_END_NS,
                            "confirmation_end_ns": CHECKED_NS}]),
    ):
        before = document_bytes(documents)
        assert confirmation_causality(documents[FIRST]) == {
            "status": status, "checked_by_role": {"writer": CHECKED_NS}, "late_observations": violations,
        }
        assert document_bytes(documents) == before


def test_oracle_inclusive_boundary_and_parent_observation_scope():
    from verification.budget_confirmation_oracle import confirmation_causality

    control, _ = writer_pair()
    watch = control[FIRST]["children"]["writer"]
    watch["result"]["budget_rss"]["end"]["monotonic_ns"] = CHECKED_NS
    # 부모 proc 표본의 기존 C1 규칙은 이 자체 관측 전용 검산의 범위 밖이다.
    watch["samples"][0]["monotonic_ns"] = CHECKED_NS + 1
    assert CHECKED_NS < watch["samples"][0]["monotonic_ns"] < watch["outputs"][-1]["monotonic_ns"]
    before = document_bytes(control)
    assert confirmation_causality(control[FIRST]) == {
        "status": "valid", "checked_by_role": {"writer": CHECKED_NS}, "late_observations": [],
    }
    assert document_bytes(control) == before


def test_oracle_compares_budget_and_phase_per_confirmed_role():
    from verification.budget_confirmation_oracle import confirmation_causality

    trial = fixture_documents()[SECOND]
    prep, gate = (trial["children"][role] for role in ("prep", "gate"))
    for watch in (prep, gate):
        record_confirmation(watch, watch["samples"][0]["monotonic_ns"] + 1, 100_000_000)
    prep_checked = 2_100_000_009
    gate_checked = 2_300_000_009
    for observation in (*gate["result"]["budget_rss"].values(), *gate["result"]["phases"].values()):
        observation["monotonic_ns"] = gate_checked + 1
    assert confirmation_causality(trial) == {
        "status": "invalid",
        "checked_by_role": {"prep": prep_checked, "gate": gate_checked},
        "late_observations": [
            {"field": f"children.gate.result.{field}.monotonic_ns",
             "observed_ns": gate_checked + 1, "confirmation_end_ns": gate_checked}
            for field in ("budget_rss.start", "budget_rss.end", "phases.gate_start", "phases.gate_end")
        ],
    }


def test_oracle_with_no_recorded_confirmation_is_not_applicable():
    from verification.budget_confirmation_oracle import confirmation_causality

    documents = fixture_documents()
    before = document_bytes(documents)
    trials = [trial for name, trial in documents.items() if name != SUMMARY]
    assert len(trials) == 27  # 합성 메타데이터이며 실행 사례 수가 아니다.
    expected = {"status": "not_applicable", "checked_by_role": {}, "late_observations": []}
    assert all(confirmation_causality(trial) == expected for trial in trials)
    partial = {"status": "failed", "children": {"writer": {"exit_transition": {"monotonic_ns": None}}}}
    assert confirmation_causality(partial) == expected
    assert document_bytes(documents) == before
