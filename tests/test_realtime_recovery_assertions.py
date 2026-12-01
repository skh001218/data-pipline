import pytest

from realtime.recovery_assertions import (
    FAULT_POINTS,
    QueryTarget,
    assert_recovery,
    compare_queryable_latency,
    queryable_latency,
)


def mart_row(**overrides):
    return {
        "metric": "events_1m",
        "window_start": 60_000,
        "window_end": 120_000,
        "dimension": "view",
        "revision": 8,
        "result": '{"count": 4, "extra": []}',
        "status": "provisional",
        "updated_at": 125_000,
        "job_version": "r4",
    } | overrides


def test_recovery_matches_all_three_points_with_quoted_clickhouse_numbers():
    first = mart_row()
    second = mart_row(dimension="purchase")
    recovered = {
        point: [
            second,
            mart_row(
                window_start="60000",
                window_end="120000",
                revision="8",
                updated_at="125000",
                result='{"extra":[],"count":4}',
            ),
        ]
        for point in FAULT_POINTS
    }
    assert assert_recovery([first, second], recovered) == {
        "baseline": 2,
        **dict.fromkeys(FAULT_POINTS, 2),
    }


@pytest.mark.parametrize(
    ("observed", "message"),
    [
        ([], "missing="),
        ([mart_row(), mart_row()], "duplicate mart key"),
        ([mart_row(), mart_row(dimension="purchase")], "extra=\\[\\("),
        ([mart_row(revision=7)], "changed=\\[\\("),
        ([mart_row(result='{"count":true,"extra":[]}')], "changed=\\[\\("),
        ([mart_row(updated_at=125_001)], "changed=\\[\\("),
    ],
)
def test_recovery_rejects_mismatched_observed_rows(observed, message):
    recovered = dict.fromkeys(FAULT_POINTS, [mart_row()])
    recovered["after_sink_before_checkpoint"] = observed
    with pytest.raises(AssertionError, match=message):
        assert_recovery([mart_row()], recovered)


def test_recovery_requires_baseline_and_every_fault_observation():
    with pytest.raises(AssertionError, match="expected recovery observations"):
        assert_recovery([mart_row()], {})
    with pytest.raises(AssertionError, match="baseline has no observed mart rows"):
        assert_recovery([], dict.fromkeys(FAULT_POINTS, []))


def test_recovery_detects_small_decimal_differences_in_large_amounts():
    baseline = [mart_row(result='{"amount":9007199254740992.01}')]
    recovered = dict.fromkeys(FAULT_POINTS, baseline)
    recovered["after_checkpoint"] = [mart_row(result='{"amount":9007199254740992.02}')]
    with pytest.raises(AssertionError, match=r"changed=\[\("):
        assert_recovery(baseline, recovered)


def test_latency_uses_first_revision_visible_in_query_and_event_time():
    key = ("events_1m", 60_000, "view")
    targets = {
        "first": QueryTarget(100_000, key, 8),
        "late": QueryTarget(100_500, key, 9),
    }
    polls = [
        (101_000, []),
        (102_000, [mart_row(revision=7), mart_row(dimension="purchase", revision=9)]),
        (103_000, [mart_row(revision="8", updated_at=101_000)]),
        (111_000, [mart_row(revision=10, updated_at=102_000)]),
        (115_000, [mart_row(revision=10)]),
    ]
    assert queryable_latency(targets, polls) == {
        "samples_ms": {"first": 3_000, "late": 10_500},
        "p95_ms": 10_500,
        "max_ms": 10_500,
        "meets_target": False,
    }


def test_latency_rejects_missing_or_invalid_observations():
    target = {"event": QueryTarget(100_000, ("events_1m", 60_000, "view"), 8)}
    with pytest.raises(AssertionError, match="query visibility missing"):
        queryable_latency(target, [(101_000, [mart_row(revision=7)])])
    with pytest.raises(AssertionError, match="query observed before event"):
        queryable_latency(target, [(99_999, [mart_row()])])
    with pytest.raises(ValueError, match="timestamp order"):
        queryable_latency(target, [(101_000, []), (100_999, [mart_row()])])


def test_latency_comparison_reports_nearest_rank_and_changes_for_each_fault():
    key = ("events_1m", 60_000, "view")
    targets = {str(i): QueryTarget(100_000, key, i) for i in range(1, 21)}
    runs = {}
    for extra_ms, scenario in enumerate(("baseline", *FAULT_POINTS)):
        runs[scenario] = (
            targets,
            [
                (110_000 + extra_ms, [mart_row(revision=19)]),
                (120_000 + extra_ms, [mart_row(revision=20)]),
            ],
        )
    report = compare_queryable_latency(runs)
    assert report["baseline"]["p95_ms"] == 10_000
    assert report["baseline"]["max_ms"] == 20_000
    assert report["baseline"]["meets_target"]
    for extra_ms, point in enumerate(FAULT_POINTS, start=1):
        assert report[point]["p95_delta_ms"] == extra_ms
        assert not report[point]["meets_target"]

    runs["after_checkpoint"] = ({"different": next(iter(targets.values()))}, [])
    with pytest.raises(AssertionError, match="sample IDs differ from baseline"):
        compare_queryable_latency(runs)
