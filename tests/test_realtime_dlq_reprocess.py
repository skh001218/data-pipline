import base64
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest


@pytest.fixture
def replay(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from realtime import dlq_reprocess

    return dlq_reprocess


def envelope(raw=b"{}", **changes):
    record = {
        "topic": "shop.events.raw",
        "partition": 0,
        "offset": 42,
        "raw_b64": base64.b64encode(raw).decode("ascii"),
        "received_at": 1764540000000,
        "classification": "malformed",
        "reason": "invalid event",
    }
    record.update(changes)
    return json.dumps(record).encode("utf-8") + b"\n"


class FakeProducer:
    def __init__(self, outcomes=()):
        self.outcomes = iter(outcomes)
        self.published = []
        self.on_delivery = None

    def produce(self, topic, *, value, on_delivery):
        assert self.on_delivery is None
        self.published.append((topic, value))
        self.on_delivery = on_delivery

    def flush(self, timeout):
        assert timeout > 0
        error = next(self.outcomes, None)
        self.on_delivery(error, object())
        self.on_delivery = None
        return 0


def test_replays_edited_and_binary_bytes_and_scopes_duplicates_to_original_position(replay):
    corrected = '{"event_id":"same","brand":"수정"}  \n'.encode()
    binary = b"\x00\xff\r\n"
    producer = FakeProducer()
    result = replay.reprocess(
        [envelope(raw_b64=base64.b64encode(corrected).decode("ascii")),
         envelope(corrected, reason="updated note"),
         envelope(corrected, partition=1), envelope(binary, offset=43),
         envelope(b"", offset=44)],
        lambda: producer, report=pytest.fail,
    )
    assert result == replay.ReplayCounts(restored=4, duplicates=1)
    assert producer.published == [
        ("shop.events.raw", raw) for raw in (corrected, corrected, binary, b"")
    ]


@pytest.mark.parametrize(("invalid", "message"), [
    (envelope(raw_b64="Yg"), "invalid raw_b64"),
    (envelope(raw_b64="Yh=="), "canonical Base64"),
    (envelope(raw_b64=None), "Base64 string"),
    (envelope(partition=True), "invalid original Kafka"),
    (envelope(offset=2**63), "invalid original Kafka"),
    (b'{"raw_b64":"AA==","raw_b64":"AQ=="}\n', "duplicate JSON field"),
    (b'\xff\n', "utf-8"),
    (envelope(b"abcd", offset=99), "exceeds 3 bytes"),
    (envelope(b"abc", offset=42), "conflicting payload"),
])
def test_rejects_invalid_input_before_sending_any_record(replay, invalid, message):
    diagnostics = []
    result = replay.reprocess(
        [envelope(), envelope(), invalid],
        lambda: pytest.fail("producer must not be initialized"), max_raw_bytes=3,
        report=diagnostics.append,
    )
    assert result == replay.ReplayCounts(failed=2, duplicates=1)
    assert message in diagnostics[0]
    assert diagnostics[0].startswith("line 3:")


def test_counts_acknowledged_records_and_delivery_errors(replay):
    producer = FakeProducer(["broker rejected", None])
    diagnostics = []
    result = replay.reprocess(
        [envelope(b"123", offset=1), envelope(b"456", offset=2)],
        lambda: producer, max_raw_bytes=3, report=diagnostics.append,
    )
    assert result == replay.ReplayCounts(restored=1, failed=1)
    assert "broker rejected" in diagnostics[0]
    assert len(producer.published) == 2


@pytest.mark.parametrize("pending", [0, 1])
def test_missing_ack_stops_the_run_and_counts_unsent_records_as_failed(replay, pending):
    producer = FakeProducer()
    producer.flush = lambda _timeout: pending
    diagnostics = []
    result = replay.reprocess(
        [envelope(offset=1), envelope(offset=2)],
        lambda: producer, report=diagnostics.append,
    )
    assert result == replay.ReplayCounts(failed=2)
    assert len(producer.published) == 1
    assert "delivery was not confirmed" in diagnostics[0]


@pytest.mark.parametrize(("outcome", "exit_code"), [(None, 0), ("broker rejected", 1)])
def test_cli_reports_counts_and_configures_acknowledgments(
    replay, outcome, exit_code, monkeypatch, tmp_path, capsys
):
    producer = FakeProducer([outcome])
    settings = {}

    def configure(config):
        settings.update(config)
        return producer

    monkeypatch.setitem(sys.modules, "confluent_kafka", SimpleNamespace(Producer=configure))
    source = tmp_path / "dlq.jsonl"
    source.write_bytes(envelope())
    assert replay.main([str(source)]) == exit_code
    captured = capsys.readouterr()
    assert json.loads(captured.out) == {
        "restored": 1 - exit_code, "failed": exit_code, "duplicates": 0
    }
    assert settings["acks"] == "all"
    assert settings["enable.idempotence"] is True
    assert producer.published == [("shop.events.raw", b"{}")]
