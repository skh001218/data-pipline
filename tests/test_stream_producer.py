"""실제 SDK를 시작하지 않는 유한 전송 접점 시험. ACK는 합성 더블의 응답이다."""
import inspect
from types import SimpleNamespace as NS

import pytest

from ingest.stream_capture import validate_captured_offsets
from ingest.stream_replay import encode_replay_record


GEN = "Replay_5-A"
TOPIC = "shop.events.replay." + GEN
I64_MAX = (1 << 63) - 1


def entrypoint():
    # 소스가 없는 부모 RED도 실제 공개 모듈 import 경로로 드러낸다.
    from ingest.stream_producer import send_prepared_replay
    return send_prepared_replay


class StrictJVM:
    """ABI에 있는 호출만 노출하고 모든 호출 순서를 메모리에 기록한다."""
    def __init__(self, *, metadata=None, failure=None, close_failure=None,
                 ctor_failure=None, fail_at="get"):
        self.trace = []
        self.properties = {}
        self.sent = []
        self.metadata = metadata
        self.failure = failure
        self.close_failure = close_failure
        self.ctor_failure = ctor_failure
        self.fail_at = fail_at
        self.milliseconds = object()
        self.duration = object()
        self.java = NS(util=NS(Properties=self.make_properties,
                              concurrent=NS(TimeUnit=NS(MILLISECONDS=self.milliseconds))),
                       time=NS(Duration=NS(ofMillis=self.of_millis)))
        self.org = NS(apache=NS(kafka=NS(clients=NS(producer=NS(
            KafkaProducer=self.make_producer, ProducerRecord=self.make_record)))))

    def make_properties(self):
        self.trace.append(("Properties",))
        owner = self

        class Properties:
            def setProperty(self, key, value):
                assert type(key) is str and type(value) is str
                assert key not in owner.properties
                owner.properties[key] = value
                owner.trace.append(("setProperty", key, value))
        self.props = Properties()
        return self.props

    def make_producer(self, properties):
        assert properties is self.props
        self.trace.append(("KafkaProducer",))
        if self.ctor_failure:
            raise self.ctor_failure
        # 추가 SDK 메서드나 gateway 종료는 노출하지 않는다.
        return NS(send=self.send, close=self.close)

    def make_record(self, topic, partition, key, value):
        assert topic == TOPIC and type(partition) is int and partition == 0
        assert key is None or type(key) is bytearray
        assert value is None or type(value) is bytearray
        self.trace.append(("ProducerRecord", topic, partition, key, value))
        return (topic, partition, key, value)

    def send(self, record):
        self.trace.append(("send", len(self.sent)))
        self.sent.append(record)
        if self.failure and self.fail_at == "send":
            raise self.failure
        return NS(get=self.get)

    def get(self, timeout, unit):
        assert type(timeout) is int and timeout == self.expected_ack_timeout
        assert unit is self.milliseconds
        self.trace.append(("get", timeout, unit))
        if self.failure and self.fail_at == "get":
            raise self.failure
        coordinate = self.metadata or (TOPIC, 0, 41 + len(self.sent) - 1)

        def read(name, value):
            self.trace.append((name,))
            if self.failure and self.fail_at == name:
                raise self.failure
            return value
        return NS(topic=lambda: read("topic", coordinate[0]),
                  partition=lambda: read("partition", coordinate[1]),
                  offset=lambda: read("offset", coordinate[2]))

    def of_millis(self, timeout):
        assert type(timeout) is int and timeout == self.expected_close_timeout
        self.trace.append(("Duration.ofMillis", timeout))
        return self.duration

    def close(self, duration):
        assert duration is self.duration
        self.trace.append(("close",))
        if self.close_failure:
            raise self.close_failure


def invoke(jvm, *, records=None, on_event=None, **changes):
    arguments = dict(bootstrap_servers="127.0.0.1:19092", run_generation=GEN,
                     start_offset=41, records=iter(()) if records is None else records,
                     on_event=(lambda event: None) if on_event is None else on_event,
                     request_timeout_ms=17, delivery_timeout_ms=29,
                     ack_timeout_ms=37, close_timeout_ms=43)
    arguments.update(changes)
    jvm.expected_ack_timeout = arguments["ack_timeout_ms"]
    jvm.expected_close_timeout = arguments["close_timeout_ms"]
    return entrypoint()(jvm, **arguments)


def event_recorder(jvm, events):
    def record(event):
        assert type(event) is dict
        events.append(event.copy())
        jvm.trace.append(("event", event["kind"], event.get("seq")))
    return record


def names(jvm):
    return [call[0] for call in jvm.trace]


def two_records(pulled):
    # 다음 입력을 미리 당기면 실패가 드러나도록 lazy iterator를 사용한다.
    for seq in range(2):
        pulled.append(seq)
        yield (b"key", b"raw")


def test_exact_required_api():
    parameters = inspect.signature(entrypoint()).parameters
    assert list(parameters) == ("jvm bootstrap_servers run_generation start_offset records "
                                "on_event request_timeout_ms delivery_timeout_ms "
                                "ack_timeout_ms close_timeout_ms").split()
    assert all(p.default is inspect.Parameter.empty for p in parameters.values())
    assert all(p.kind == inspect.Parameter.KEYWORD_ONLY
               for name, p in parameters.items() if name != "jvm")


def test_two_prepared_encoder_records_sdk_chain_and_capture_gate():
    # 기존 encoder 출력 그대로 전송한다. 실제 broker/capture 실행의 증거는 아니다.
    prepared = [encode_replay_record(
        event_id=letter * 64, run_generation=GEN, session_key=" 사용자|세션 ",
        original_event_ts="1970-01-01 00:00:00 UTC", original_us=0,
        T0_us=1, t0_us=0, num=1, den=1, sent_at_us=2,
        replay_batch_id="batch-0", event_type="view", category_id=None,
        price=" +001.2300 ") for letter in ("a", "b")]
    jvm, events = StrictJVM(), []
    result = invoke(jvm, records=iter(prepared), on_event=event_recorder(jvm, events))
    assert result == dict(attempt_count=2, ack_count=2, last_ack_offset=42)
    assert events == [dict(kind="attempt", seq=0),
                      dict(kind="ack", seq=0, topic=TOPIC, partition=0, offset=41),
                      dict(kind="attempt", seq=1),
                      dict(kind="ack", seq=1, topic=TOPIC, partition=0, offset=42)]
    assert [(bytes(r[2]), bytes(r[3])) for r in jvm.sent] == prepared
    assert jvm.properties == {
        "bootstrap.servers": "127.0.0.1:19092",
        "key.serializer": "org.apache.kafka.common.serialization.ByteArraySerializer",
        "value.serializer": "org.apache.kafka.common.serialization.ByteArraySerializer",
        "enable.idempotence": "true", "acks": "all",
        "max.in.flight.requests.per.connection": "1", "linger.ms": "0",
        "request.timeout.ms": "17", "delivery.timeout.ms": "29", "max.block.ms": "37",
    }
    calls = names(jvm)
    first = calls.index("event")
    assert calls[first:] == ["event", "ProducerRecord", "send", "get", "topic",
                             "partition", "offset", "event"] * 2 + ["Duration.ofMillis", "close"]
    gate = validate_captured_offsets(start_offset=41, end_offset_exclusive=43,
                                    classified_offsets=iter((41, 42)),
                                    acknowledged_offsets=(e["offset"] for e in events if e["kind"] == "ack"))
    assert gate == dict(captured_record_count=2, classified_record_count=2,
                        ack_event_count=2, acked_record_count=2, stored_without_ack=0)


def test_raw_nullable_byteslike_are_not_reparsed_or_rewritten():
    # malformed와 tombstone 경계 바이트를 encoder로 수선하지 않는다.
    jvm = StrictJVM()
    invoke(jvm, records=iter(((None, memoryview(b"\xff{ not-json")),
                             (bytearray(b""), None))))
    assert jvm.sent == [(TOPIC, 0, None, bytearray(b"\xff{ not-json")),
                        (TOPIC, 0, bytearray(b""), None)]


def test_invalid_configuration_before_any_sdk_constructor():
    # 구성의 각 필수 경계를 작은 고정 목록으로 확인한다.
    invalid = [dict(bootstrap_servers=v) for v in (
        "localhost:9092", "127.0.0.1:0", "127.0.0.1:65536", "127.0.0.1:1,127.0.0.1:2")]
    invalid += [dict(run_generation=v) for v in ("", "한글", "x.y", "a\n", "a" * 232)]
    invalid += [dict(start_offset=v) for v in (True, -1, 1.0, I64_MAX + 1)]
    invalid += [dict(on_event=False), dict(delivery_timeout_ms=16)]
    for field in ("request_timeout_ms", "delivery_timeout_ms", "ack_timeout_ms", "close_timeout_ms"):
        invalid += [{field: v} for v in (True, 0, 1.5)]
        invalid.append({field: (1 << 31) if field in ("request_timeout_ms", "delivery_timeout_ms") else (1 << 63)})
    for changes in invalid:
        jvm = StrictJVM()
        with pytest.raises((TypeError, ValueError, OverflowError)):
            invoke(jvm, **changes)
        assert jvm.trace == []


@pytest.mark.parametrize("coordinate", [("foreign", 0, 41), (TOPIC, 1, 41),
                                         (TOPIC, 0, 42), (TOPIC, 0, I64_MAX + 1)])
def test_bad_ack_coordinates_stop_before_next_input(coordinate):
    jvm, events, pulled = StrictJVM(metadata=coordinate), [], []
    with pytest.raises((ValueError, TypeError, OverflowError)):
        invoke(jvm, records=two_records(pulled), on_event=event_recorder(jvm, events))
    assert pulled == [0] and len(jvm.sent) == 1
    assert not any(e["kind"] == "ack" for e in events)
    assert events[0] == dict(kind="attempt", seq=0)
    assert events[1]["kind"] == "error" and events[1]["ack_state"] == "unknown"
    assert names(jvm).count("get") == names(jvm).count("close") == 1


@pytest.mark.parametrize("fail_at", ["send", "get", "offset"])
def test_sdk_failure_preserves_original_and_never_retries(fail_at):
    failure = TimeoutError("synthetic")
    jvm, events, pulled = StrictJVM(failure=failure, fail_at=fail_at), [], []
    with pytest.raises(TimeoutError) as caught:
        invoke(jvm, records=two_records(pulled), on_event=event_recorder(jvm, events))
    assert caught.value is failure
    assert pulled == [0] and len(jvm.sent) == 1
    assert events == [dict(kind="attempt", seq=0),
                      dict(kind="error", seq=0, error_type="TimeoutError", ack_state="unknown")]
    assert names(jvm).count("get") == (0 if fail_at == "send" else 1)
    assert names(jvm).count("close") == 1


@pytest.mark.parametrize("kind", ["attempt", "ack"])
def test_callback_failure_not_retried_and_stops_input(kind):
    failure = RuntimeError("callback")
    jvm, events, pulled = StrictJVM(), [], []

    def callback(event):
        events.append(event.copy())
        if event["kind"] == kind:
            raise failure
    with pytest.raises(RuntimeError) as caught:
        invoke(jvm, records=two_records(pulled), on_event=callback)
    assert caught.value is failure and pulled == [0]
    assert [e["kind"] for e in events] == (["attempt"] if kind == "attempt" else ["attempt", "ack"])
    assert len(jvm.sent) == (0 if kind == "attempt" else 1)
    assert names(jvm).count("close") == 1


@pytest.mark.parametrize("callback_fails", [False, True])
def test_primary_and_cleanup_failures_keep_primary(callback_fails):
    failure, cleanup = TimeoutError("primary"), OSError("cleanup")
    jvm, events = StrictJVM(failure=failure, close_failure=cleanup), []

    def callback(event):
        events.append(event.copy())
        if callback_fails and event["kind"] == "error":
            raise RuntimeError("error recorder unavailable")
    with pytest.raises(TimeoutError) as caught:
        invoke(jvm, records=iter(((b"k", b"v"),)), on_event=callback)
    assert caught.value is failure
    assert names(jvm).count("close") == 1
    # 오류 기록 callback이 실패했다면 재호출하지 않는다. 기록 가능할 때는 close도 남긴다.
    assert [e.get("error_type") for e in events if e["kind"] == "error"] == (
        ["TimeoutError"] if callback_fails else ["TimeoutError", "OSError"])


def test_close_only_failure_cannot_return_success():
    failure = OSError("cleanup")
    jvm = StrictJVM(close_failure=failure)
    with pytest.raises(OSError) as caught:
        invoke(jvm)
    assert caught.value is failure and names(jvm).count("close") == 1


def test_empty_summary_and_constructor_failure_close_ownership():
    jvm = StrictJVM()
    assert invoke(jvm) == dict(attempt_count=0, ack_count=0, last_ack_offset=None)
    assert names(jvm).count("close") == 1 and not jvm.sent
    failure = RuntimeError("constructor")
    jvm = StrictJVM(ctor_failure=failure)
    with pytest.raises(RuntimeError) as caught:
        invoke(jvm)
    assert caught.value is failure
    assert "close" not in names(jvm) and "Duration.ofMillis" not in names(jvm)


def test_record_validation_precedes_attempt_and_send():
    jvm, events = StrictJVM(), []
    with pytest.raises((TypeError, ValueError)):
        invoke(jvm, records=iter(((b"k", "not bytes"),)), on_event=event_recorder(jvm, events))
    assert not jvm.sent and not any(e["kind"] == "attempt" for e in events)
    assert names(jvm).count("close") == 1


def test_java_numeric_upper_bounds_are_accepted_without_narrowing_long():
    # Future와 Duration의 LONG을 Kafka INT 설정으로 잘못 좁히지 않는다.
    jvm = StrictJVM()
    assert invoke(jvm, start_offset=I64_MAX, request_timeout_ms=(1 << 31) - 1,
                  delivery_timeout_ms=(1 << 31) - 1, ack_timeout_ms=I64_MAX,
                  close_timeout_ms=I64_MAX) == dict(
                      attempt_count=0, ack_count=0, last_ack_offset=None)
    assert jvm.properties["max.block.ms"] == str(I64_MAX)
