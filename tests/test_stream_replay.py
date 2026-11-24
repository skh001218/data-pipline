"""정본 r4 재생 산식과 wire 준비만 검증하는 소형 순수 합성 시험."""
import inspect
import json

import pytest

from ingest.stream_replay import encode_replay_record, replay_event_us
from ingest.stream_wire import parse_kafka_record


I64_MAX = (1 << 63) - 1
WIRE_KEYS = {
    "event_id", "run_generation", "event_ts", "original_event_ts", "sent_at",
    "replay_batch_id", "event_type", "category_id", "price",
}


def arguments(**changes):
    # 실제 원본이나 clock 없이 epoch 원문과 명시적 재생 입력만 사용한다.
    result = dict(
        event_id="0123456789abcdef" * 4, run_generation="Replay_5-A",
        session_key=" 사용자 |세션:α / ",
        original_event_ts="1970-01-01 00:00:00 UTC", original_us=0,
        T0_us=1, t0_us=0, num=1, den=1, sent_at_us=2,
        replay_batch_id="batch-0", event_type="view",
        category_id="  카테고리 | α  ", price=" +001.2300 ",
    )
    result.update(changes)
    return result


def test_exact_required_keyword_only_api():
    # 빠진 인자를 기본 clock/배속으로 채우거나 위치 인자로 받지 않는다.
    expected = (
        (replay_event_us, "T0_us t0_us original_us num den"),
        (encode_replay_record,
         "event_id run_generation session_key original_event_ts original_us "
         "T0_us t0_us num den sent_at_us replay_batch_id event_type category_id price"),
    )
    for function, names in expected:
        parameters = inspect.signature(function).parameters
        assert list(parameters) == names.split()
        assert all(p.kind == inspect.Parameter.KEYWORD_ONLY
                   and p.default is inspect.Parameter.empty
                   for p in parameters.values())


def test_integer_floor_rational_speed_and_identical_original():
    # 비정수 나눗셈을 floor하고, 유리 배속과 같은 원시각을 정확히 보존한다.
    values = dict(T0_us=100_000_000, t0_us=1_000_000,
                  original_us=2_000_000, num=3, den=1)
    assert replay_event_us(**values) == 100_333_333
    assert replay_event_us(**values) == 100_333_333
    assert replay_event_us(**(values | dict(num=3, den=2))) == 100_666_666
    assert replay_event_us(**(values | dict(original_us=1_000_000))) == 100_000_000
    # 배속에는 int64 상한을 새로 만들지 않는다.
    huge = 1 << 80
    assert replay_event_us(**(values | dict(num=huge, den=huge))) == 101_000_000
    assert replay_event_us(T0_us=I64_MAX, t0_us=0, original_us=0,
                           num=1, den=1) == I64_MAX


def test_time_speed_and_interval_fail_closed():
    base = dict(T0_us=0, t0_us=0, original_us=1, num=1, den=1)
    for field in ("T0_us", "t0_us", "original_us"):
        for bad in (True, 1.0, -1, I64_MAX + 1):
            with pytest.raises((TypeError, ValueError, OverflowError)):
                replay_event_us(**(base | {field: bad}))
    for field in ("num", "den"):
        for bad in (True, 1.0, 0, -1):
            with pytest.raises((TypeError, ValueError, OverflowError)):
                replay_event_us(**(base | {field: bad}))
    for changes in (dict(t0_us=2), dict(T0_us=I64_MAX), dict(den=I64_MAX + 1)):
        with pytest.raises((TypeError, ValueError, OverflowError)):
            replay_event_us(**(base | changes))


def test_wire_nine_keys_preserves_raw_strings_and_is_deterministic():
    values = arguments()
    result = encode_replay_record(**values)
    assert type(result) is tuple and len(result) == 2
    key, wire = result
    assert type(key) is bytes and type(wire) is bytes
    assert key == values["session_key"].encode("utf-8")
    payload = json.loads(wire.decode("utf-8"))
    assert payload.keys() == WIRE_KEYS
    for field in ("event_id", "run_generation", "original_event_ts",
                  "replay_batch_id", "event_type", "category_id", "price"):
        assert payload[field] == values[field]
    assert payload["event_ts"] == "1970-01-01T00:00:00.000001Z"
    assert payload["sent_at"] == "1970-01-01T00:00:00.000002Z"
    assert wire == json.dumps(payload, ensure_ascii=False, allow_nan=False,
                              separators=(",", ":")).encode("utf-8")
    assert encode_replay_record(**values) == result


@pytest.mark.parametrize("category", [None, "", " \t\n"])
def test_category_missing_and_nullable_price(category):
    _, wire = encode_replay_record(**arguments(category_id=category, price=None))
    payload = json.loads(wire)
    assert payload["category_id"] is None
    assert payload["price"] is None


@pytest.mark.parametrize("epoch_us, text", [
    (1, "1970-01-01T00:00:00.000001Z"),
    (951_782_400_000_001, "2000-02-29T00:00:00.000001Z"),
    (253_402_300_799_999_999, "9999-12-31T23:59:59.999999Z"),
])
def test_integer_formatter_actual_parser_roundtrip(epoch_us, text):
    # Kafka는 열지 않는다. 합성 수신 메타데이터의 단위는 명시적으로 ms다.
    key, wire = encode_replay_record(**arguments(T0_us=epoch_us, sent_at_us=epoch_us))
    parsed = parse_kafka_record(
        topic="shop.events.replay.Replay_5-A", partition=0, offset=0,
        key=key, value=wire, kafka_timestamp_ms=1234,
        expected_generation="Replay_5-A",
    )
    assert parsed.bad is False
    assert parsed.event_ts_us == parsed.sent_at_us == epoch_us
    assert parsed.kafka_ts_us == 1_234_000
    assert parsed.raw_key == key and parsed.raw_value == wire
    assert parsed.payload["event_ts"] == parsed.payload["sent_at"] == text


def test_original_calendar_and_same_row_time_must_agree():
    # 원문 초 × 1e6과 입력 원시각이 다르면 다른 시각을 조용히 채택하지 않는다.
    for changes in (
        dict(original_us=1),
        dict(original_event_ts="1970-01-01T00:00:00.000000Z"),
        dict(original_event_ts="1900-02-29 00:00:00 UTC"),
        dict(original_event_ts="2000-02-30 00:00:00 UTC"),
    ):
        with pytest.raises((TypeError, ValueError, OverflowError)):
            encode_replay_record(**arguments(**changes))
    _, wire = encode_replay_record(**arguments(
        original_event_ts="2000-02-29 00:00:00 UTC",
        original_us=951_782_400_000_000, t0_us=951_782_400_000_000,
    ))
    assert json.loads(wire)["original_event_ts"] == "2000-02-29 00:00:00 UTC"


def test_encoder_rejects_invalid_fields_and_unrepresentable_times():
    # 공개 계약의 잘못된 타입/형식과 시각 표현 범위만 소형 사례로 확인한다.
    invalid = {
        "session_key": ("", None, 7),
        "event_id": ("a" * 63, "A" * 64),
        "run_generation": ("", "한글", "a.b", "a\n"),
        "replay_batch_id": ("", None),
        "event_type": ("unknown",),
        "category_id": (7,),
        "price": (1.25, float("nan")),
        "sent_at_us": (True, 1.0, -1, I64_MAX + 1, 253_402_300_800_000_000),
        "T0_us": (253_402_300_800_000_000,),
        "original_us": (True,),
        "num": (0,),
        "den": (False,),
    }
    for field, bad_values in invalid.items():
        for bad in bad_values:
            with pytest.raises((TypeError, ValueError, OverflowError)):
                encode_replay_record(**arguments(**{field: bad}))
    for event_type in ("view", "cart", "remove_from_cart", "purchase"):
        _, wire = encode_replay_record(**arguments(event_type=event_type, price=""))
        assert json.loads(wire)["event_type"] == event_type
        assert json.loads(wire)["price"] == ""
