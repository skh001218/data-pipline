"""생산자와 같은 결과 구조를 사용하는 비운영 합성 자료 시험."""

import hashlib
import json
from copy import deepcopy

import pytest

from ingest.stage1_budget_candidate import build_report


SCHEMA = "private.rss-synth001.r3"
MIB = 1024**2
MODES = {"writer-only": ("a", "writer"), "gate-only": ("b", "prep", "gate"),
         "combined": ("c", "combined")}
SCHEDULE = [[rows, rep, mode] for rows in (50_000, 200_000, 1_000_000)
            for rep in (1, 2, 3) for mode in MODES]
PHASES = {
    "writer": ("writer_start", "after_intermediate", "writer_end"),
    "prep": ("writer_start", "after_intermediate", "writer_end"),
    "gate": ("gate_start", "gate_end"),
    "combined": ("writer_start", "after_intermediate", "writer_end", "gate_start", "gate_end"),
}
VERSIONS = {"python": "3.13.18", "duckdb": "2.0.0", "pyarrow": "26.0.1"}
SUMMARY = "matrix-completed.json"
FIRST = "m-50000-r1-a.json"
SECOND = "m-50000-r1-b.json"
SYNTHETIC = "SYNTHETIC_NON_OPERATING_NO_APPROVAL"
REQUIRED_CODE = {
    "scripts/resource_calibration.py": "44426b9c934d74f4295453317e8ab22f5ae6a959e15a75cee7c57c2988c22bd7",
    "src/ingest/intermediate.py": "e8c8c569bce451dc163d3f4b76fda6fad1587994349e65eaf4b99bc2d06befdc",
    "src/ingest/bronze_output.py": "75b48acdbf188d79b5956cd5575c42f234ce1d0fe88b2ec83cabdd43564d9042",
    "src/ingest/split_gate.py": "0118006750f2bf9865bf17f522e2e69243565341c49839568e5a9db39fe6e891",
    "src/ingest/pipeline.py": "84640e03fe1ab4b0f3ca64ff8a1679e9a8e6574e5a42849216a9855e451a116a",
}


def digest(label):
    """합성 내용에만 해당하는 예시 SHA를 만든다."""
    return hashlib.sha256(f"SYNTHETIC/{label}".encode()).hexdigest()


def rss(peak, time):
    """프로세스를 측정하지 않고 합성 RSS 관측 한 건을 만든다."""
    return {"peak_rss_bytes": peak, "current_rss_bytes": peak - MIB, "monotonic_ns": time}


def trial_document(key, ordinal):
    """프로세스나 데이터 파일 없이 생산자의 완료 trial JSON을 조립한다."""
    rows, rep, mode = key
    _, *roles = MODES[mode]
    start = ordinal * 10**9 + 10**9
    source = digest(rows)
    writer = {"rows": rows, "files": 1, "schema_sha256": digest("schema"),
              "logical_sha256": digest(f"logical/{rows}")}
    children = {}
    for index, role in enumerate(roles):
        stamp = start + index * 200_000_000
        peak = (15 + rep + index) * MIB
        pid = 100 + ordinal * 2 + index
        phases = {phase: rss(peak, stamp + step + 2) for step, phase in enumerate(PHASES[role])}
        prior = index * 4096
        trial_bytes = prior + 4096
        setting = gate = None
        if role in ("gate", "combined"):
            setting = {"requested_bytes": 128 * MIB, "actual": "128.0 MiB", "threads": 4}
            gate = {"spill_peak_bytes": 0, "spill_samples": 1, "before_total_bytes": 12_288,
                    "before_trial_bytes": trial_bytes, "spill_limit_bytes": 2048 * MIB - trial_bytes}
        result = {
            "schema": SCHEMA, "role": role, "pid": pid, "input_sha256": source, "versions": VERSIONS.copy(),
            "code": {path: {"origin": path, "sha256": sha, "pr30_equal": True}
                     for path, sha in REQUIRED_CODE.items()},
            "phases": phases, "budget_rss": {"start": rss(peak, stamp + 1), "end": rss(peak, stamp + 10)},
            "writer": writer.copy(), "manifest": {"input_rows": rows, "bronze_rows": rows, "quarantine_rows": 0,
                                                  "partitions": [["bronze_real", "event_date=2019-10-01", rows, 1]]},
            "duckdb": setting, "gate": gate, "child_start_mem_available_bytes": 256 * MIB,
            "safety_peak_rss_bytes": peak,
        }
        children[role] = {
            "pid": pid, "reaped": True, "residual_group": False, "signals": [], "samples": [rss(peak, stamp + 8)],
            "outputs": [{"monotonic_ns": stamp, "total_bytes": 8192, "trial_bytes": prior},
                        {"monotonic_ns": stamp + 12, "total_bytes": 12_288, "trial_bytes": trial_bytes}],
            "lifetime_peak_rss_bytes": peak, "wait_peak_rss_bytes": peak, "safety_peak_rss_bytes": peak,
            "proc_vm_hwm_max_bytes": peak, "proc_max_minus_wait4_bytes": 0,
            "hwm_decrease_within_tolerance": False, "hwm_decrease_count": 0,
            "hwm_decrease_max_bytes": 0, "hwm_decrease_events": [], "result": result,
        }
    return {
        "schema": SCHEMA, "status": "completed_private_trial", "mode": mode, "rows": rows, "repetition": rep,
        "input_sha256": source, "batch_rows": 100_000, "threads": 4, "completed_roles": roles, "children": children,
        "start_mem_available_bytes": 256 * MIB, "rss_cap_bytes": 256 * MIB * 3 // 5,
        "memory_limit_request_bytes": 128 * MIB, "measured_role": role, "measured_phases": deepcopy(phases),
        "measured_lifetime_peak_rss_bytes": peak, "measured_phase_boundary_peak_rss_bytes": peak,
        "stage_elapsed_ns": {phase: phases[f"{phase}_end"]["monotonic_ns"] - phases[f"{phase}_start"]["monotonic_ns"]
                             for phase in ("writer", "gate") if f"{phase}_end" in phases},
        "writer": writer.copy(), "duckdb": deepcopy(setting), "output_high_water_bytes": trial_bytes,
        "elapsed_ns": 220_000_000,
    }


def fixture_documents():
    """27개 논리 결과와 별도 요약을 생산자 파일명으로 제공한다."""
    documents = {SUMMARY: {"schema": SCHEMA, "status": "completed_private_matrix",
                           "completed_trials": 27, "completed_trial_ids": deepcopy(SCHEDULE)}}
    for ordinal, key in enumerate(SCHEDULE):
        rows, rep, mode = key
        documents[f"m-{rows}-r{rep}-{MODES[mode][0]}.json"] = trial_document(key, ordinal)
    return documents


def analyze(documents):
    """합성 JSON만 비운영 표시와 함께 순수 보고 API에 전달한다."""
    return build_report({name: json.dumps(value).encode() for name, value in documents.items()},
                        provenance=SYNTHETIC)


def codes(report):
    """거부 사유 코드 집합을 반환한다."""
    return {issue["code"] for issue in report["issues"]}


def test_complete_report_and_policy():
    documents = fixture_documents()
    report = analyze(documents)
    assert report["matrix_status"] == "complete"
    assert report["input_provenance"] == SYNTHETIC
    assert report["actual_measurements"] is None
    assert report["operating_candidate"] == {"status": "pending_policy", "batch_rows": None,
                                            "memory_limit_bytes": None, "output_limit_bytes": None}
    assert all(question["status"] == "pending" for question in report["policy_questions"])
    assert len(report["trial_facts"]) == 27
    assert len(report["groups"]) == 9
    writer = next(group for group in report["groups"] if group["rows"] == 50_000 and group["mode"] == "writer-only")
    assert writer["repetitions"] == [1, 2, 3]
    assert writer["metrics"]["measured_lifetime_peak_rss_bytes"] == {
        "min": 16 * MIB, "max": 18 * MIB, "spread": 2 * MIB}
    assert report["trial_facts"][FIRST]["fits_diagnostic_caps"] is True
    assert report["trial_facts"][SECOND]["rss_margin_bytes"] == 256 * MIB * 3 // 5 - 17 * MIB
    assert report["trial_facts"][SECOND]["memory_request_margin_bytes"] == 0
    assert report["trial_facts"][SECOND]["output_margin_bytes"] == 2048 * MIB - 8192
    assert report["matrix_observation_bounds"]["elapsed_ns_lower_bound"] == 27 * 220_000_000
    assert report["matrix_observation_bounds"]["total_elapsed_ns"] is None
    assert report["documents"][FIRST]["value"] == documents[FIRST]
    assert len(report["documents"][FIRST]["sha256"]) == 64
    with pytest.raises(ValueError):
        build_report({}, provenance="actual")


@pytest.mark.parametrize("variant, expected_status, reason", [
    ("partial", "partial", "missing_matrix_summary"),
    ("missing", "partial", "missing_trial"),
    ("duplicate", "refused", "duplicate_trial"),
    ("malformed_id", "refused", "invalid_trial_filename"),
    ("summary_id", "refused", "invalid_matrix_ids"),
    ("unknown_trial", "refused", "unknown_trial_status"),
    ("unknown_summary", "refused", "unknown_matrix_status"),
])
def test_missing_duplicate_and_unknown(variant, expected_status, reason):
    documents = fixture_documents()
    if variant == "partial":
        documents = {FIRST: documents[FIRST]}
    elif variant == "missing":
        del documents[SECOND]
    elif variant == "duplicate":
        documents["trial-50000-1-writer-only.json"] = documents[FIRST]
    elif variant == "malformed_id":
        documents["m-050000-r1-a.json"] = documents.pop(FIRST)
    elif variant == "summary_id":
        documents[SUMMARY]["completed_trial_ids"][0][0] = "50000"
    elif variant == "unknown_trial":
        documents[FIRST]["status"] = "finished"
    elif variant == "unknown_summary":
        documents[SUMMARY]["status"] = "finished"
    report = analyze(documents)
    assert report["matrix_status"] == expected_status
    assert reason in codes(report)
    assert {n: item["value"] for n, item in report["documents"].items()} == documents
    assert report["operating_candidate"]["batch_rows"] is None


@pytest.mark.parametrize("path, value, reason", [
    (("batch_rows",), True, "trial_context_mismatch"),
    (("rows",), 50_000.0, "trial_context_mismatch"),
    (("repetition",), True, "trial_context_mismatch"),
    (("threads",), 3, "trial_context_mismatch"),
    (("mode",), "Writer-only", "trial_context_mismatch"),
    (("schema",), "private.rss-synth001.r2", "trial_context_mismatch"),
    (("input_sha256",), "A" * 64, "trial_context_mismatch"),
    (("elapsed_ns",), -1, "invalid_trial_counter"),
    (("elapsed_ns",), 900 * 10**9 + 1, "trial_time_budget_exceeded"),
    (("children", "writer", "result", "versions", "duckdb"), "2.1.0", "version_mismatch"),
    (("children", "writer", "result", "code", "src/ingest/intermediate.py", "sha256"), "0" * 64, "code_pin_mismatch"),
    (("children", "writer", "samples", 0, "current_rss_bytes"), True, "invalid_rss_observation"),
    (("children", "writer", "samples", 0, "current_rss_bytes"), -1, "invalid_rss_observation"),
    (("children", "writer", "samples", 0, "peak_rss_bytes"), 256 * MIB, "rss_budget_exceeded"),
])
def test_invalid_types_pins_and_caps(path, value, reason):
    documents = fixture_documents()
    target = documents[FIRST]
    for field in path[:-1]:
        target = target[field]
    target[path[-1]] = value
    report = analyze(documents)
    assert report["matrix_status"] == "refused"
    assert reason in codes(report)
    assert report["documents"][FIRST]["value"] == documents[FIRST]


def test_bad_json_keeps_original_text():
    for contents in (b'{"rows": NaN}', b'{"rows": Infinity}', b'{"rows": 1e999}',
                     b'{"rows": 1, "rows": 2}', b'{"rows":', b'{} {}'):
        report = build_report({FIRST: contents}, provenance=SYNTHETIC)
        assert report["matrix_status"] == "refused"
        assert "invalid_json" in codes(report)
        assert report["documents"][FIRST]["invalid_json_hex"] == contents.hex()
        json.dumps(report, allow_nan=False)


def test_abort_keeps_complete_and_failed_evidence():
    documents = fixture_documents()
    failure = documents[SECOND]
    failure.update(status="failed", failed_stage="gate", reasons=["rss_budget_exceeded"],
                   partial_phases={"gate_start": failure["children"]["gate"]["result"]["phases"]["gate_start"]},
                   completed_roles=["prep"])
    failure["children"]["gate"].pop("result")
    for key in ("measured_role", "measured_phases", "measured_lifetime_peak_rss_bytes",
                "measured_phase_boundary_peak_rss_bytes", "stage_elapsed_ns", "writer", "duckdb",
                "output_high_water_bytes", "elapsed_ns"):
        del failure[key]
    abort = {"schema": SCHEMA, "status": "aborted", "stage": "trial", "reasons": ["rss_budget_exceeded"],
             "fixture_rows": 50_000, "failed_trial_id": SCHEDULE[1],
             "completed_trials": 1, "completed_trial_ids": SCHEDULE[:1],
             "cancelled_trials": 25, "cancelled_trial_ids": SCHEDULE[2:]}
    report = analyze({"matrix-aborted.json": abort, FIRST: documents[FIRST], "m-50000-r1-b-failed.json": failure})
    assert report["matrix_status"] == "aborted"
    assert "matrix_aborted" in codes(report)
    assert list(report["trial_facts"]) == [FIRST]
    assert report["documents"]["m-50000-r1-b-failed.json"]["value"] == failure
    assert report["documents"]["matrix-aborted.json"]["value"] == abort
    assert report["groups"][0]["repetitions"] == [1]


@pytest.mark.parametrize("gap, case, expected", [
    (2 * MIB, "proc_drop", "complete"),
    (2 * MIB + 1, "proc_drop", "refused"),
    (1, "phase_drop", "refused"),
    (3 * MIB, "no_exit", "complete"),
    (2 * MIB, "exit", "complete"),
    (2 * MIB + 1, "exit", "refused"),
    (0, "late_exit", "refused"),
])
def test_counter_specific_a3_and_c1(gap, case, expected):
    documents = fixture_documents()
    trial = documents[FIRST]
    watch = trial["children"]["writer"]
    result = watch["result"]
    wait = watch["wait_peak_rss_bytes"]
    proc_peak = wait + gap
    stamp = watch["samples"][0]["monotonic_ns"]
    watch["samples"][0] = rss(proc_peak, stamp)
    watch["proc_vm_hwm_max_bytes"] = proc_peak
    watch["proc_max_minus_wait4_bytes"] = gap
    watch["safety_peak_rss_bytes"] = result["safety_peak_rss_bytes"] = proc_peak
    if case == "proc_drop":
        watch["samples"].append(rss(wait, stamp + 1))
        if gap <= 2 * MIB:
            watch.update(hwm_decrease_within_tolerance=True, hwm_decrease_count=1, hwm_decrease_max_bytes=gap,
                         hwm_decrease_events=[{"previous_peak_rss_bytes": proc_peak, "current_peak_rss_bytes": wait,
                                               "decrease_bytes": gap, "previous_monotonic_ns": stamp,
                                               "monotonic_ns": stamp + 1}])
    elif case == "phase_drop":
        result["budget_rss"]["start"]["peak_rss_bytes"] = proc_peak
    elif case in ("exit", "late_exit"):
        start = stamp + 1
        delay = 10**9 + (case == "late_exit")
        watch["exit_transition"] = {
            "monotonic_ns": start, "status": {"name_present": True, "state": "Z", "pid": watch["pid"]},
            "confirmation_delay_ns": delay, "wait_peak_rss_bytes": wait,
            "confirmation_poll_started_ns": [start, start + 75_000_000],
            "confirmation_poll_gaps_ns": [75_000_000], "confirmation_poll_max_gap_ns": 75_000_000,
            "confirmation_poll_over_50ms_count": 1,
        }
        if gap:
            watch["exit_transition"].update(wait4_shortfall_bytes=gap, wait4_shortfall_within_tolerance=gap <= 2 * MIB)
        # 1초 확인 동안 watchdog과 그 뒤의 출력 관측은 마지막 poll 이후까지 이어진다.
        watch["outputs"][-1]["monotonic_ns"] = start + delay + 1
        trial["elapsed_ns"] = delay + 20
    report = analyze(documents)
    assert report["matrix_status"] == expected
    if expected == "complete":
        evidence = report["trial_facts"][FIRST]["children"]["writer"]
        assert evidence["proc_max_minus_wait4_bytes"] == gap
        if case == "exit":
            assert evidence["exit_confirmation_poll_max_gap_ns"] == 75_000_000
        if case == "proc_drop":
            assert evidence["hwm_decrease_count"] == 1
    else:
        reason = "invalid_exit_transition" if case == "late_exit" else "rss_observations_inconsistent"
        assert reason in codes(report)


def test_malformed_digest_and_cross_context_refuse_without_repair():
    documents = fixture_documents()
    # 형식은 맞아도 같은 행 수의 trial에 다른 입력 지문을 연결하면 거부한다.
    other = digest("other")
    trial = documents[FIRST]
    trial["children"]["writer"]["result"]["input_sha256"] = trial["input_sha256"] = other
    report = analyze(documents)
    assert report["matrix_status"] == "refused"
    assert "input_digest_mismatch" in codes(report)
    assert report["documents"][FIRST]["value"]["input_sha256"] == other
    assert report["matrix_observation_bounds"]["elapsed_ns_lower_bound"] == 18 * 220_000_000
    bad_hash = "a" * 63
    trial["children"]["writer"]["result"]["writer"]["logical_sha256"] = bad_hash
    report = analyze(documents)
    assert "invalid_writer_observation" in codes(report)
    assert report["documents"][FIRST]["value"]["children"]["writer"]["result"]["writer"]["logical_sha256"] == bad_hash


def test_r3_total_time_is_only_an_observed_lower_bound():
    documents = fixture_documents()
    for name, trial in documents.items():
        if name != SUMMARY:
            # 각 trial은 한도 이내지만 관측된 합은 전체 한도를 초과한다.
            trial["elapsed_ns"] = 300 * 10**9
    report = analyze(documents)
    assert report["matrix_status"] == "refused"
    assert "total_time_budget_exceeded" in codes(report)
    assert report["matrix_observation_bounds"]["elapsed_ns_lower_bound"] == 8100 * 10**9
    assert report["matrix_observation_bounds"]["total_elapsed_ns"] is None
    assert all(fact["fits_diagnostic_caps"] is True for fact in report["trial_facts"].values())


def test_gate_only_prep_safety_separate_from_measured_facts():
    documents = fixture_documents()
    trial = documents[SECOND]
    prep = trial["children"]["prep"]
    peak = 25 * MIB
    prep["samples"][0]["peak_rss_bytes"] = peak
    prep.update(proc_vm_hwm_max_bytes=peak, proc_max_minus_wait4_bytes=peak - prep["wait_peak_rss_bytes"],
                safety_peak_rss_bytes=peak)
    prep["result"]["safety_peak_rss_bytes"] = peak
    report = analyze(documents)
    assert report["matrix_status"] == "complete"
    facts = report["trial_facts"][SECOND]
    assert facts["trial_safety_peak_rss_bytes"] == peak
    assert facts["measured_lifetime_peak_rss_bytes"] == 17 * MIB
    assert facts["measured_phase_boundary_peak_rss_bytes"] == 17 * MIB
    assert facts["duckdb_actual"] == "128.0 MiB"
    assert facts["stage_elapsed_ns"] == {"gate": 1}
