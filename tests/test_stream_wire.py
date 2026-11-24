"""Kafka 원문을 정규화 sink와 잇기 전 wire 계약을 검사한다."""
import importlib.util

def test_wire_parser_entrypoint_exists():
    """DB stage 함수만으로 Kafka 원문 검증을 구현했다고 간주하지 않는다."""
    assert importlib.util.find_spec("ingest.stream_wire") is not None, "Kafka 원문 wire 파서가 없다"
    from ingest.stream_wire import parse_kafka_record, DecodedKafkaRecord, WireGenerationMismatch
    assert callable(parse_kafka_record)
    assert isinstance(DecodedKafkaRecord, type) and issubclass(WireGenerationMismatch, ValueError)


# 이 파일의 기대 시각은 production 파서와 독립인 고정 정수 리터럴이다.
from dataclasses import FrozenInstanceError, is_dataclass
import json

import pytest


GENERATION = "wire-fixture"
TOPIC = "shop.events.replay.wire-fixture"
RAW_KEY = b"\xff|fixture"
RAW_VALUE = (
    b'{"event_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",'
    b'"run_generation":"wire-fixture","event_ts":"2000-03-01T00:00:00.000001Z",'
    b'"original_event_ts":"2019-10-01 00:00:00 UTC",'
    b'"sent_at":"2000-03-01T00:00:00.999999Z","replay_batch_id":"batch-fixture",'
    b'"event_type":"view","category_id":null,"price":" 001.2300 "}'
)
EXPECTED_PAYLOAD = {
    "event_id": "a" * 64,
    "run_generation": "wire-fixture",
    "event_ts": "2000-03-01T00:00:00.000001Z",
    "original_event_ts": "2019-10-01 00:00:00 UTC",
    "sent_at": "2000-03-01T00:00:00.999999Z",
    "replay_batch_id": "batch-fixture",
    "event_type": "view",
    "category_id": None,
    "price": " 001.2300 ",
}


def _parse(**overrides):
    # 합성 입력만 전달하며 실제 Kafka/DB/서비스에 연결하지 않는다.
    from ingest.stream_wire import parse_kafka_record
    arguments = {
        "topic": TOPIC, "partition": 0, "offset": 7,
        "key": RAW_KEY, "value": RAW_VALUE,
        "kafka_timestamp_ms": 951868800123,
        "expected_generation": GENERATION,
    }
    arguments.update(overrides)
    return parse_kafka_record(**arguments)


def _wire_with(**changes):
    # 필드 오류는 독립 fixture에서 만들고 기대값은 파서로 계산하지 않는다.
    payload = dict(EXPECTED_PAYLOAD)
    payload.update(changes)
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def _assert_bad(record, raw_value):
    from ingest.stream_wire import DecodedKafkaRecord
    assert isinstance(record, DecodedKafkaRecord)
    assert record.bad is True
    assert record.raw_key == RAW_KEY
    assert record.raw_value == raw_value
    assert record.event_ts_us is None
    assert record.sent_at_us is None
    assert record.kafka_timestamp_ms == 951868800123
    assert record.kafka_ts_us == 951868800123000


def test_r2_oracle_normal_raw_payload_and_frozen_record(capsys):
    """9개 원문 값과 1µs/999999µs를 보존하고 공개 레코드는 동결한다."""
    record = _parse()
    assert is_dataclass(record)
    assert record.bad is False
    assert (record.topic, record.partition, record.offset) == (TOPIC, 0, 7)
    assert record.run_generation == GENERATION
    assert record.raw_key == b"\xff|fixture"
    assert record.raw_value == RAW_VALUE
    assert record.payload == EXPECTED_PAYLOAD
    # 2000-01-01 epoch 초 946684800 + 윤년의 1~2월 60일 = 951868800.
    assert type(record.event_ts_us) is int
    assert record.event_ts_us == 951868800000001
    assert record.sent_at_us == 951868800999999
    assert record.kafka_timestamp_ms == 951868800123
    assert record.kafka_ts_us == 951868800123000
    with pytest.raises(FrozenInstanceError):
        record.bad = True
    captured = capsys.readouterr()
    assert captured.out == captured.err == ""


def test_r2_oracle_exact_millisecond_and_mutable_input_copy():
    """밀리초 배수도 그대로 두며 bytearray와 memoryview 원본 변경을 격리한다."""
    key_buffer = bytearray(RAW_KEY)
    value_buffer = bytearray(RAW_VALUE.replace(b".000001Z", b".123000Z"))
    record = _parse(key=key_buffer, value=memoryview(value_buffer))
    key_buffer[:] = b"x" * len(key_buffer)
    value_buffer[:] = b"x" * len(value_buffer)
    assert type(record.raw_key) is bytes
    assert type(record.raw_value) is bytes
    assert record.raw_key == b"\xff|fixture"
    assert record.raw_value == RAW_VALUE.replace(b".000001Z", b".123000Z")
    assert record.bad is False
    assert record.event_ts_us == 951868800123000
    assert record.sent_at_us == 951868800999999


@pytest.mark.parametrize("raw_value", [
    b"not-json",  # 필수 비JSON 사례
    RAW_VALUE.replace(b',"price":" 001.2300 "', b""),  # 필수 키 누락
    RAW_VALUE.replace(b".000001Z", b".00001Z"),  # 소수 여섯 자리 아님
    RAW_VALUE.replace(b"2000-03-01T", b"1900-02-29T"),  # 비윤년의 잘못된 날짜
    b"\xff", None, b"[]",  # 엄격 UTF-8, tombstone, 최상위 객체
    b'{"run_generation":"wire-fixture","run_generation":"wire-fixture"}',
    b'{"run_generation":"wire-fixture","price":NaN}',
    _wire_with(run_generation=3),
], ids=["non-json", "keys", "time-format", "calendar", "utf8", "null-value",
        "non-object", "duplicate-key", "nan", "non-string-generation"])
def test_r2_oracle_malformed_preserves_raw_and_clears_times(raw_value):
    """잘못된 값은 topic 세대에 귀속하고 두 이벤트 시각을 모두 비운다."""
    record = _parse(value=raw_value)
    _assert_bad(record, raw_value)
    assert record.run_generation == GENERATION


@pytest.mark.parametrize("foreign_topic", [False, True], ids=["payload", "topic"])
def test_r2_oracle_generation_mismatch_precedes_malformed(foreign_topic, capsys):
    """세대 혼입은 다른 필드 오류보다 먼저 실패하고 예외에 원문을 붙인다."""
    from ingest.stream_wire import WireGenerationMismatch
    raw_value = b"not-json" if foreign_topic else b'{"run_generation":"foreign-fixture","event_ts":3}'
    topic = "shop.events.replay.foreign-fixture" if foreign_topic else TOPIC
    with pytest.raises(WireGenerationMismatch) as caught:
        _parse(topic=topic, value=raw_value)
    _assert_bad(caught.value.raw_record, raw_value)
    assert caught.value.raw_record.topic == topic
    for private in ("foreign-fixture", "wire-fixture", "not-json", "event_ts"):
        assert private not in str(caught.value)
    captured = capsys.readouterr()
    assert captured.out == captured.err == ""


@pytest.mark.parametrize("overrides", [
    {"expected_generation": ""},
    {"topic": None},
    {"partition": True},
    {"partition": 1},
    {"offset": "7"},
    {"offset": True},
    {"offset": -1},
    {"kafka_timestamp_ms": True},
    {"kafka_timestamp_ms": -1},
    {"key": "not-bytes"},
    {"value": "not-bytes"},
], ids=["empty-generation", "topic-type", "bool-partition", "partition",
        "offset-type", "bool-offset", "offset-negative", "bool-ms", "negative-ms", "key-type", "value-type"])
def test_r2_oracle_configuration_errors_fail_closed(overrides):
    """메타데이터·입력 타입 오류를 malformed 성공 반환으로 삼키지 않는다."""
    from ingest.stream_wire import WireGenerationMismatch
    with pytest.raises(ValueError) as caught:
        _parse(**overrides)
    assert not isinstance(caught.value, WireGenerationMismatch)
