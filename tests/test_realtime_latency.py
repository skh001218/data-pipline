from io import BytesIO
import json
from types import SimpleNamespace

import pytest

from realtime import verify_latency as latency


def test_nearest_rank_p95_and_empty_samples():
    assert latency.nearest_rank_p95([]) is None
    assert latency.nearest_rank_p95([3, 1, 2]) == 3
    assert latency.nearest_rank_p95(range(20, 0, -1)) == 19


def sample(source=100, kafka=110, query=None):
    value = latency.Sample("sample", source, b"payload")
    if kafka is not None:
        value.raw = latency.RawRecord(value.payload, 7, kafka)
    value.query_ms.update(query or {})
    return value


@pytest.mark.parametrize(
    "value, absent_poll, message",
    [
        (sample(kafka=90), None, "timestamps out of order"),
        (sample(query={"events_1m": 109}), None, "timestamps out of order"),
        (sample(), 109, "timestamps out of order"),
        (sample(kafka=None, query={"events_1m": 120}), None, "matching raw Kafka record"),
    ],
)
def test_invalid_time_order(value, absent_poll, message):
    with pytest.raises(ValueError, match=message):
        latency.summarize([value], 1, absent_poll)


def test_complete_time_uses_last_mart_and_allows_equal_timestamps():
    marks = dict.fromkeys(latency.METRICS, 100)
    marks["top_products_5m"] = 107
    rows, summaries = latency.summarize([sample(kafka=100, query=marks)], 1, 107)
    assert rows[0]["source_to_kafka_ms"] == 0
    assert rows[0]["kafka_to_all_marts_ms"] == 7
    assert rows[0]["source_to_events_1m_ms"] == 0
    assert rows[0]["missing_marts"] == []
    assert summaries["source_to_all_marts_ms"]["p95_upper_approx_ms"] == 7


def test_partial_mart_or_missing_kafka_does_not_publish_complete_case_p95():
    missing_raw = sample(kafka=None)
    partial = sample(query={"events_1m": 120})
    rows, summaries = latency.summarize([missing_raw, partial], 2, 130)
    assert rows[0]["kafka_log_append_ms"] is None
    assert rows[0]["right_censored_at_ms"] is None
    assert rows[1]["right_censored_at_ms"] == 130
    assert rows[1]["missing_marts"] == list(latency.METRICS[1:])
    assert summaries["source_to_events_1m_ms"] == {
        "observed": 1, "requested": 2, "p95_upper_approx_ms": None,
    }
    assert summaries["source_to_all_marts_ms"]["p95_upper_approx_ms"] is None


def test_window_uses_current_minute_except_near_boundary():
    assert latency.choose_window(185_000, 8, 1) == (185_000, 240_000)
    assert latency.choose_window(230_000, 8, 1) == (240_000, 300_000)
    assert latency.choose_window(230_000, 8, 0) == (230_000, 240_000)


def check_rows(expected, actual):
    assert actual == expected


def test_only_batch_final_row_matches_exact_oracle_revision_and_content():
    expected_row = {"metric": "events_1m", "window_start": 60_000,
                    "dimension": "purchase", "revision": 9, "result": '{"count":2}'}
    expected = {"events_1m": expected_row}
    old = expected_row | {"revision": "8"}
    other_window = expected_row | {"window_start": 120_000}

    assert latency.observe_marts(expected, [old, other_window], check_rows) == {}
    assert latency.observe_marts(expected, [expected_row], check_rows) == expected
    for bad in (expected_row | {"revision": 10}, expected_row | {"result": '{"count":1}'}):
        with pytest.raises(AssertionError):
            latency.observe_marts(expected, [bad], check_rows)


class FakeClock:
    seconds = 385.0

    def monotonic(self):
        return self.seconds

    def time_ns(self):
        return round(self.seconds * 1_000_000_000)

    def sleep(self, seconds):
        self.seconds += seconds


class RawReader:
    def __init__(self, log, clock):
        self.log = log
        self.clock = clock
        self.records = []

    def poll(self, _timeout):
        data = self.log.getvalue().splitlines()
        if len(self.records) == len(data):
            return None
        payload = data[len(self.records)]
        offset = 100 + len(self.records)
        timestamp = json.loads(payload)["event_ts"] + 1
        if self.clock.time_ns() // 1_000_000 < timestamp:
            return None
        self.records.append(latency.RawRecord(payload, offset, timestamp))
        return SimpleNamespace(
            error=lambda: None, value=lambda: payload, partition=lambda: 0,
            offset=lambda: offset, timestamp=lambda: (2, timestamp),
        )


@pytest.mark.parametrize("profile", ["normal", "sparse", "burst"])
@pytest.mark.parametrize("visible", [False, True])
def test_profile_is_bounded_and_appends_only_sampled_purchases(monkeypatch, profile, visible):
    clock = FakeClock()
    monkeypatch.setattr(latency, "time", clock)
    log = BytesIO()
    log.name = "probe.jsonl"
    consumer = RawReader(log, clock)

    def query_marts(base):
        assert base == 300_000
        if not visible:
            return []
        accepted = [item.accepted for item in latency.classify(consumer.records)]
        return latency.aggregate(accepted)

    args = SimpleNamespace(profile=profile, samples=3, poll_interval=0.5, timeout=45)
    verifier = SimpleNamespace(query_marts=query_marts, check_rows=check_rows)
    report = latency.run_profile(args, log, consumer, verifier, 2, "probe")
    records = [json.loads(line) for line in log.getvalue().splitlines()]
    stamps = [record["event_ts"] for record in records]
    assert len(records) == 3
    assert all(record["event_type"] == "purchase" for record in records)
    assert all(record["original_event_ts"] == record["event_ts"] for record in records)
    if profile == "burst":
        assert stamps[0] == stamps[-1]
    else:
        assert stamps[-1] - stamps[0] >= (500 if profile == "normal" else 2000)
    assert report["status"] == ("observed" if visible else "right_censored")
    assert report["visibility"] == "conservative batch-final provisional visibility"
    assert set(report["expected_marts"]) == set(latency.METRICS)
    assert all(row["revision"] == 102 for row in report["expected_marts"].values())
    assert report["expected_marts"]["revenue_1m"]["result"] == '{"purchase_count":3,"revenue":"10.50"}'
    assert report["summary"]["source_to_kafka_ms"]["p95_upper_approx_ms"] == 1
    p95 = report["summary"]["source_to_all_marts_ms"]["p95_upper_approx_ms"]
    if visible:
        assert p95 == stamps[-1] - stamps[0] + 100
        assert report["observed_marts"] == report["expected_marts"]
    else:
        assert p95 is None
        assert report["observed_marts"] == {}
        assert all(row["missing_marts"] == list(latency.METRICS) for row in report["samples"])
        assert 15_000 <= report["last_successful_poll_ms"] - stamps[-1] <= 15_150


def test_profile_with_missing_raw_is_incomplete_and_never_queries_marts(monkeypatch):
    clock = FakeClock()
    monkeypatch.setattr(latency, "time", clock)
    log = BytesIO()
    log.name = "probe.jsonl"
    args = SimpleNamespace(profile="burst", samples=2, poll_interval=0.5, timeout=45)
    consumer = SimpleNamespace(poll=lambda _timeout: None)
    report = latency.run_profile(args, log, consumer, None, 2, "probe")
    assert report["status"] == "incomplete"
    assert clock.monotonic() <= 400.15
    assert report["expected_marts"] == {}
    assert report["last_successful_poll_ms"] is None
    assert report["summary"]["source_to_kafka_ms"]["observed"] == 0
