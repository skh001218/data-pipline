"""외부 입출력 없이 Kafka 원문과 UTC 시각을 보존하는 wire 파서."""

from dataclasses import dataclass
import json
import re


@dataclass(frozen=True)
class DecodedKafkaRecord:
    topic: str
    partition: int
    offset: int
    kafka_timestamp_ms: int
    raw_key: bytes | None
    raw_value: bytes | None
    run_generation: str
    bad: bool
    payload: dict | None
    event_ts_us: int | None
    sent_at_us: int | None
    kafka_ts_us: int


class WireGenerationMismatch(ValueError):
    """세대 혼입으로 배치를 중단하며 원문 레코드를 호출자에게 돌려준다."""

    def __init__(self, raw_record: DecodedKafkaRecord):
        super().__init__("Kafka wire generation mismatch")
        self.raw_record = raw_record


_KEYS = frozenset((
    "event_id", "run_generation", "event_ts", "original_event_ts", "sent_at",
    "replay_batch_id", "event_type", "category_id", "price",
))
_EVENT_ID = re.compile(r"[0-9a-f]{64}")
_WIRE_TIME = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z")
_ORIGINAL_TIME = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2} UTC")
_EVENT_TYPES = frozenset(("view", "cart", "remove_from_cart", "purchase"))


def _raw_bytes(value):
    if value is None:
        return None
    if not isinstance(value, (bytes, bytearray, memoryview)):
        raise ValueError("Invalid Kafka wire byte container")
    try:
        return bytes(value)
    except (ValueError, TypeError):
        raise ValueError("Invalid Kafka wire byte container") from None


def _object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Invalid Kafka wire JSON")
        result[key] = value
    return result


def _constant(_value):
    raise ValueError("Invalid Kafka wire JSON")


def _utc_us(value, pattern, *, fractional):
    if not isinstance(value, str) or pattern.fullmatch(value) is None:
        raise ValueError("Invalid Kafka wire timestamp")
    year, month, day = int(value[:4]), int(value[5:7]), int(value[8:10])
    hour, minute, second = int(value[11:13]), int(value[14:16]), int(value[17:19])
    # 그레고리력의 윤년과 달력 범위를 정수만으로 검증한다.
    leap = year % 4 == 0 and (year % 100 != 0 or year % 400 == 0)
    month_days = (31, 29 if leap else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31)
    if (not 1 <= year <= 9999 or not 1 <= month <= 12
            or not 1 <= day <= month_days[month - 1]
            or hour > 23 or minute > 59 or second > 59):
        raise ValueError("Invalid Kafka wire timestamp")
    previous_year = year - 1
    # 1970년 이전도 음수 epoch로 정확히 표현하며 소수 여섯 자리를 보존한다.
    days = (365 * previous_year + previous_year // 4 - previous_year // 100
            + previous_year // 400 + sum(month_days[:month - 1]) + day - 1 - 719162)
    microseconds = int(value[20:26]) if fractional else 0
    return ((days * 24 + hour) * 3600 + minute * 60 + second) * 1_000_000 + microseconds


def parse_kafka_record(*, topic, partition, offset, key, value,
                       kafka_timestamp_ms, expected_generation) -> DecodedKafkaRecord:
    """메타데이터와 세대를 먼저 확인한 뒤 정확한 9개 필드를 검증한다."""
    if not isinstance(expected_generation, str) or not expected_generation:
        raise ValueError("Invalid expected Kafka wire generation")
    if not isinstance(topic, str):
        raise ValueError("Invalid Kafka wire topic")
    if (type(partition) is not int or partition != 0
            or type(offset) is not int or offset < 0
            or type(kafka_timestamp_ms) is not int or kafka_timestamp_ms < 0):
        raise ValueError("Invalid Kafka wire metadata")
    raw_key, raw_value = _raw_bytes(key), _raw_bytes(value)

    def record(payload=None, event_ts_us=None, sent_at_us=None, bad=True):
        return DecodedKafkaRecord(
            topic=topic, partition=partition, offset=offset,
            kafka_timestamp_ms=kafka_timestamp_ms, raw_key=raw_key,
            raw_value=raw_value, run_generation=expected_generation,
            bad=bad, payload=payload, event_ts_us=event_ts_us, sent_at_us=sent_at_us,
            kafka_ts_us=kafka_timestamp_ms * 1000,
        )

    # 해석 불가능한 value라도 topic 세대 혼입은 먼저 배치를 실패시킨다.
    if topic != "shop.events.replay." + expected_generation:
        raise WireGenerationMismatch(record())
    if raw_value is None:
        return record()
    try:
        payload = json.loads(raw_value.decode("utf-8"), object_pairs_hook=_object,
                             parse_constant=_constant)
    except (UnicodeError, ValueError, RecursionError):
        return record()
    if not isinstance(payload, dict):
        return record()
    generation = payload.get("run_generation")
    # 읽을 수 있는 문자열 세대는 다른 필드의 오류보다 우선한다.
    if isinstance(generation, str) and generation != expected_generation:
        raise WireGenerationMismatch(record(payload))
    if payload.keys() != _KEYS:
        return record(payload)
    if (not isinstance(generation, str) or not generation
            or not isinstance(payload["event_id"], str)
            or _EVENT_ID.fullmatch(payload["event_id"]) is None
            or not isinstance(payload["replay_batch_id"], str)
            or not payload["replay_batch_id"]
            or not isinstance(payload["event_type"], str)
            or payload["event_type"] not in _EVENT_TYPES
            or any(payload[name] is not None and not isinstance(payload[name], str)
                   for name in ("category_id", "price"))):
        return record(payload)
    try:
        event_ts_us = _utc_us(payload["event_ts"], _WIRE_TIME, fractional=True)
        sent_at_us = _utc_us(payload["sent_at"], _WIRE_TIME, fractional=True)
        _utc_us(payload["original_event_ts"], _ORIGINAL_TIME, fractional=False)
    except ValueError:
        return record(payload)
    return record(payload, event_ts_us, sent_at_us, bad=False)
