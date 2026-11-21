"""BUDGET-M2 역할별 디스크 계수의 합성 반례와 정상 대조군."""

import pytest

from test_budget_time_binding import assert_non_operating, assert_refused
from test_stage1_budget_candidate import FIRST, SECOND, analyze, fixture_documents


COMBINED = "m-50000-r1-c.json"
TRIAL_LIMIT_BYTES = 2048 * 1024**2


@pytest.mark.parametrize(("name", "role"), [(FIRST, "writer"), (SECOND, "prep"), (COMBINED, "combined")])
def test_initial_role_trial_increment_cannot_exceed_physical_total(name, role):
    documents = fixture_documents()
    outputs = documents[name]["children"][role]["outputs"]
    for output in outputs:
        output["total_bytes"] = 0
    assert outputs[-1]["trial_bytes"] == 4096
    assert assert_refused(documents, name) == [{
        "code": "output_counter_mismatch",
        "document": name,
        "field": f"children.{role}.outputs[1].trial_bytes",
        "notes": {"scope": "completed_child_output_observation", "prior_output_bytes": 0,
                  "total_bytes": 0, "trial_bytes": 4096},
    }]


def test_initial_role_binds_every_sample_even_when_totals_look_consistent():
    documents = fixture_documents()
    watch = documents[FIRST]["children"]["writer"]
    middle = {"monotonic_ns": watch["outputs"][0]["monotonic_ns"] + 6, "total_bytes": 1, "trial_bytes": 2}
    watch["outputs"].insert(1, middle)
    issues = assert_refused(documents, FIRST)
    assert [(issue["code"], issue["field"]) for issue in issues] == [
        ("output_counter_mismatch", "children.writer.outputs[1].trial_bytes")]


def test_initial_role_accepts_equal_counters_and_later_decreases():
    documents = fixture_documents()
    trial = documents[FIRST]
    watch = trial["children"]["writer"]
    first, last = watch["outputs"]
    watch["outputs"].insert(1, {"monotonic_ns": first["monotonic_ns"] + 6, "total_bytes": 4096, "trial_bytes": 4096})
    last.update(total_bytes=0, trial_bytes=0)
    report = analyze(documents)
    assert report["matrix_status"] == "complete"
    assert report["issues"] == []
    assert report["trial_facts"][FIRST]["output_high_water_bytes"] == 4096
    assert report["trial_facts"][FIRST]["observed_total_disk_high_water_bytes"] == 8192
    assert_non_operating(report)


def test_gate_keeps_prep_high_water_when_physical_storage_falls():
    documents = fixture_documents()
    trial = documents[SECOND]
    prep, gate = (trial["children"][role] for role in ("prep", "gate"))
    prep["outputs"].insert(1, {"monotonic_ns": prep["outputs"][0]["monotonic_ns"] + 6,
                               "total_bytes": 20_480, "trial_bytes": 16_384})
    prep["outputs"][-1].update(total_bytes=2048, trial_bytes=0)
    gate["outputs"][0].update(total_bytes=4096, trial_bytes=16_384)
    gate["outputs"][-1].update(total_bytes=3072, trial_bytes=17_408)
    gate["result"]["gate"].update(before_total_bytes=3072, before_trial_bytes=18_432, spill_peak_bytes=2048,
                                  spill_limit_bytes=TRIAL_LIMIT_BYTES - 18_432)
    trial["output_high_water_bytes"] = 20_480

    report = analyze(documents)
    assert report["matrix_status"] == "complete"
    assert report["issues"] == []
    assert report["documents"][SECOND]["value"] == trial
    fact = report["trial_facts"][SECOND]
    assert fact["fits_diagnostic_caps"] is True
    assert fact["children"]["prep"]["output_high_water_bytes"] == 16_384
    assert fact["children"]["gate"]["output_high_water_bytes"] == 20_480
    assert fact["children"]["gate"]["observed_total_disk_high_water_bytes"] == 4096
    assert report["matrix_observation_bounds"]["disk_bytes_lower_bound"] == 20_480
    assert_non_operating(report)


@pytest.mark.parametrize("initial", [4095, 4097])
def test_first_gate_counter_matches_prep_high_water(initial):
    documents = fixture_documents()
    documents[SECOND]["children"]["gate"]["outputs"][0]["trial_bytes"] = initial
    issues = assert_refused(documents, SECOND)
    assert issues == [{
        "code": "gate_prior_output_mismatch",
        "document": SECOND,
        "field": "children.gate.outputs[0].trial_bytes",
        "notes": {"scope": "completed_child_output_observation", "prior_output_bytes": 4096,
                  "total_bytes": 8192, "trial_bytes": initial},
    }]


def test_combined_before_observation_still_binds_zero_prior_increment():
    documents = fixture_documents()
    gate = documents[COMBINED]["children"]["combined"]["result"]["gate"]
    gate["before_total_bytes"] = gate["before_trial_bytes"] - 1
    issues = assert_refused(documents, COMBINED)
    assert [(issue["code"], issue["field"]) for issue in issues] == [
        ("invalid_gate_observation", "children.combined")]
