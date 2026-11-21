"""BUDGET-M1 완료 자료 경계의 합성 반례와 정상 대조군."""

import hashlib
import json
from copy import deepcopy

import pytest

from test_stage1_budget_candidate import FIRST, SCHEMA, SCHEDULE, SECOND, analyze, fixture_documents, rss


SECOND_NS = 10**9
POLL_GAP_NS = 75_000_000


def shift_child_clock(trial, role, offset):
    """시각만 이동하고 단계별 소요 시간과 RSS는 보존한다."""
    result = trial["children"][role]["result"]
    budget = result["budget_rss"]
    for sample in [budget["start"], *result["phases"].values(), budget["end"]]:
        sample["monotonic_ns"] += offset
    if role == trial["measured_role"]:
        trial["measured_phases"] = deepcopy(result["phases"])


def add_exit_confirmation(watch, gap=POLL_GAP_NS):
    """C1의 내부 기록이 일치하는 합성 종료 확인을 추가한다."""
    stamp = watch["samples"][-1]["monotonic_ns"] + 1
    watch["exit_transition"] = {
        "monotonic_ns": stamp,
        "status": {"name_present": True, "state": "Z", "pid": watch["pid"]},
        "confirmation_delay_ns": SECOND_NS,
        "wait_peak_rss_bytes": watch["wait_peak_rss_bytes"],
        "confirmation_poll_started_ns": [stamp, stamp + gap],
        "confirmation_poll_gaps_ns": [gap],
        "confirmation_poll_max_gap_ns": gap,
        "confirmation_poll_over_50ms_count": int(gap > 50_000_000),
    }
    return stamp


def assert_non_operating(report):
    """관측 검증의 결과에 운영값이 채워지지 않았는지 확인한다."""
    assert report["actual_measurements"] is None
    assert report["operating_candidate"] == {
        "status": "pending_policy",
        "batch_rows": None,
        "memory_limit_bytes": None,
        "output_limit_bytes": None,
    }
    assert report["matrix_observation_bounds"]["total_elapsed_ns"] is None
    assert report["matrix_observation_bounds"]["total_disk_high_water_bytes"] is None


def assert_refused(documents, name):
    """문서를 보존하고 거부된 trial을 그룹과 관측 하한에서 제외한다."""
    trial = documents[name]
    report = analyze(documents)
    assert report["matrix_status"] == "refused"
    assert name not in report["trial_facts"]
    assert report["documents"][name]["value"] == trial
    assert report["documents"][name]["sha256"] == hashlib.sha256(json.dumps(trial).encode()).hexdigest()
    group = next(group for group in report["groups"]
                 if (group["rows"], group["mode"]) == (trial["rows"], trial["mode"]))
    assert group["repetitions"] == [2, 3]
    assert report["matrix_observation_bounds"]["elapsed_ns_lower_bound"] == 26 * 220_000_000
    assert_non_operating(report)
    return [issue for issue in report["issues"] if issue["document"] == name]


def assert_watch_issue(documents, name, role, field, observed, **extra):
    """위반한 시각과 해당 역할의 부모 관측 범위가 함께 남는지 확인한다."""
    issues = assert_refused(documents, name)
    watch = documents[name]["children"][role]
    assert issues == [{
        "code": "child_timestamp_outside_watch",
        "document": name,
        "field": f"children.{role}.{field}",
        "notes": {
            "scope": "completed_child_parent_watch_interval",
            "watch_first_ns": watch["outputs"][0]["monotonic_ns"],
            "watch_last_ns": watch["outputs"][-1]["monotonic_ns"],
            "observed_ns": observed,
            **extra,
        },
    }]


@pytest.mark.parametrize("offset", [10**12, -1000], ids=["pinned-clock-shift", "before-first"])
def test_shifted_child_clock_is_refused(offset):
    documents = fixture_documents()
    trial = documents[FIRST]
    original_elapsed = trial["stage_elapsed_ns"].copy()
    shift_child_clock(trial, "writer", offset)
    assert trial["stage_elapsed_ns"] == original_elapsed
    start = trial["children"]["writer"]["result"]["budget_rss"]["start"]["monotonic_ns"]
    assert_watch_issue(documents, FIRST, "writer", "result.budget_rss.start.monotonic_ns", start)


def test_pinned_exit_poll_after_parent_watch_is_refused():
    documents = fixture_documents()
    watch = documents[FIRST]["children"]["writer"]
    stamp = add_exit_confirmation(watch)
    assert_watch_issue(documents, FIRST, "writer", "exit_transition.confirmation_poll_started_ns[1]",
                       stamp + POLL_GAP_NS)


def test_confirmation_end_after_last_is_refused_with_polls_inside():
    documents = fixture_documents()
    trial = documents[FIRST]
    watch = trial["children"]["writer"]
    stamp = add_exit_confirmation(watch)
    end = stamp + SECOND_NS
    watch["outputs"][-1]["monotonic_ns"] = end - 1
    trial["elapsed_ns"] = SECOND_NS + 20
    assert_watch_issue(documents, FIRST, "writer", "exit_transition.confirmation_delay_ns", end,
                       exit_observed_ns=stamp, confirmation_delay_ns=SECOND_NS)


@pytest.mark.parametrize("side", ["before", "after"])
def test_proc_sample_outside_watch_is_refused(side):
    documents = fixture_documents()
    watch = documents[FIRST]["children"]["writer"]
    stamp = (watch["outputs"][0]["monotonic_ns"] - 1 if side == "before"
             else watch["outputs"][-1]["monotonic_ns"] + 1)
    watch["samples"][0]["monotonic_ns"] = stamp
    assert_watch_issue(documents, FIRST, "writer", "samples[0].monotonic_ns", stamp)


def test_exit_transition_outside_watch_is_refused():
    documents = fixture_documents()
    watch = documents[FIRST]["children"]["writer"]
    stamp = watch["outputs"][-1]["monotonic_ns"] + 1
    watch["samples"][0]["monotonic_ns"] = stamp - 1
    assert add_exit_confirmation(watch) == stamp
    assert_watch_issue(documents, FIRST, "writer", "exit_transition.monotonic_ns", stamp)


def test_phase_and_budget_end_are_bound_separately():
    documents = fixture_documents()
    trial = documents[FIRST]
    watch = trial["children"]["writer"]
    result = watch["result"]
    after = watch["outputs"][-1]["monotonic_ns"] + 1
    result["budget_rss"]["end"]["monotonic_ns"] = after
    assert_watch_issue(documents, FIRST, "writer", "result.budget_rss.end.monotonic_ns", after)

    result["phases"]["writer_end"]["monotonic_ns"] = after
    trial["measured_phases"] = deepcopy(result["phases"])
    trial["stage_elapsed_ns"]["writer"] = after - result["phases"]["writer_start"]["monotonic_ns"]
    assert_watch_issue(documents, FIRST, "writer", "result.phases.writer_end.monotonic_ns", after)


@pytest.mark.parametrize("role, other", [("prep", "gate"), ("gate", "prep")])
def test_gate_only_uses_each_roles_own_watch(role, other):
    documents = fixture_documents()
    trial = documents[SECOND]
    watches = trial["children"]
    offset = (watches[other]["outputs"][0]["monotonic_ns"] - watches[role]["outputs"][0]["monotonic_ns"])
    shift_child_clock(trial, role, offset)
    start = watches[role]["result"]["budget_rss"]["start"]["monotonic_ns"]
    assert_watch_issue(documents, SECOND, role, "result.budget_rss.start.monotonic_ns", start)


@pytest.mark.parametrize("tail", [0, 1], ids=["exact-boundary", "pinned-control"])
def test_consistent_one_second_confirmation_is_accepted(tail):
    documents = fixture_documents()
    trial = documents[FIRST]
    watch = trial["children"]["writer"]
    stamp = add_exit_confirmation(watch)
    first = watch["outputs"][0]["monotonic_ns"]
    last = stamp + SECOND_NS + tail
    watch["outputs"][-1]["monotonic_ns"] = last
    trial["elapsed_ns"] = last - first if tail == 0 else SECOND_NS + 20
    report = analyze(documents)
    assert report["matrix_status"] == "complete"
    assert report["issues"] == []
    fact = report["trial_facts"][FIRST]
    assert fact["fits_diagnostic_caps"] is True
    assert fact["children"]["writer"]["exit_confirmation_poll_max_gap_ns"] == POLL_GAP_NS
    assert_non_operating(report)


def test_all_observable_endpoints_are_inclusive():
    documents = fixture_documents()
    trial = documents[FIRST]
    watch = trial["children"]["writer"]
    first, last = [output["monotonic_ns"] for output in watch["outputs"]]
    watch["samples"] = [rss(watch["wait_peak_rss_bytes"], t) for t in (first, last)]
    result = watch["result"]
    result["budget_rss"]["start"]["monotonic_ns"] = result["phases"]["writer_start"]["monotonic_ns"] = first
    result["budget_rss"]["end"]["monotonic_ns"] = result["phases"]["writer_end"]["monotonic_ns"] = last
    trial["measured_phases"] = deepcopy(result["phases"])
    trial["elapsed_ns"] = trial["stage_elapsed_ns"]["writer"] = last - first
    report = analyze(documents)
    assert report["matrix_status"] == "complete"
    assert report["trial_facts"][FIRST]["fits_diagnostic_caps"] is True
    assert_non_operating(report)


def test_whole_gate_only_watch_span_includes_gap_between_roles():
    documents = fixture_documents()
    trial = documents[SECOND]
    watches = trial["children"]
    first = watches["prep"]["outputs"][0]["monotonic_ns"]
    last = watches["gate"]["outputs"][-1]["monotonic_ns"]
    trial["elapsed_ns"] = last - first - 1
    issues = assert_refused(documents, SECOND)
    assert issues == [{
        "code": "trial_observation_mismatch",
        "document": SECOND,
        "field": "elapsed_ns",
        "notes": {
            "scope": "completed_trial_recorded_watch_span",
            "watch_first_ns": first,
            "watch_last_ns": last,
            "watch_span_ns": last - first,
            "trial_elapsed_ns": last - first - 1,
            "role_watches_ordered": True,
            "stage_elapsed_ns": {"gate": 1},
        },
    }]


def test_overlapping_role_watches_keep_the_existing_refusal():
    documents = fixture_documents()
    watches = documents[SECOND]["children"]
    watches["prep"]["outputs"][-1]["monotonic_ns"] = watches["gate"]["outputs"][0]["monotonic_ns"] + 1
    issues = assert_refused(documents, SECOND)
    assert len(issues) == 1
    assert issues[0]["code"] == "trial_observation_mismatch"
    assert issues[0]["field"] == "elapsed_ns"
    assert issues[0]["notes"]["role_watches_ordered"] is False


def test_failed_trial_keeps_partial_clock_evidence():
    documents = fixture_documents()
    trial = documents[FIRST]
    watch = trial["children"]["writer"]
    del watch["result"]
    watch["outputs"] = watch["outputs"][:1]
    watch["exit_transition"] = {"monotonic_ns": None, "confirmation_delay_ns": None}
    trial.update(status="failed", completed_roles=[], failed_stage="writer", reasons=["observation_failed"],
                 partial_phases={"writer_start": deepcopy(trial["measured_phases"]["writer_start"])})
    abort = {
        "schema": SCHEMA, "status": "aborted", "stage": "trial", "reasons": ["observation_failed"],
        "fixture_rows": 50_000, "failed_trial_id": SCHEDULE[0],
        "completed_trials": 0, "completed_trial_ids": [], "cancelled_trials": 26,
        "cancelled_trial_ids": SCHEDULE[1:],
    }
    name = "m-50000-r1-a-failed.json"
    report = analyze({"matrix-aborted.json": abort, name: trial})
    assert report["matrix_status"] == "aborted"
    assert {issue["code"] for issue in report["issues"]} == {"matrix_aborted", "failed_trial"}
    assert report["trial_facts"] == {}
    assert report["documents"][name]["value"] == trial
    assert_non_operating(report)


def test_existing_type_and_summary_errors_take_precedence():
    documents = fixture_documents()
    trial = documents[FIRST]
    shift_child_clock(trial, "writer", 10**12)
    trial["measured_phases"]["writer_start"]["monotonic_ns"] = True
    issues = assert_refused(documents, FIRST)
    assert issues == [{"code": "trial_observation_mismatch", "document": FIRST, "field": "measured_phases"}]
    trial["children"]["writer"]["samples"][0]["monotonic_ns"] = True
    issues = assert_refused(documents, FIRST)
    assert issues == [{"code": "invalid_rss_observation", "document": FIRST, "field": "children.writer.samples"}]
