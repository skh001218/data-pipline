"""준비된 유한 wire 바이트를 주입된 gateway로 전송하고 실제 ACK만 기록한다.

세대·일정·원문·영속 manifest 및 관리 API는 호출자 소유다. 이 모듈은
SDK를 시작하거나 환경을 읽지 않으며 작업 수준 재전송을 하지 않는다.
"""

import re


_INT_MAX = (1 << 31) - 1
_LONG_MAX = (1 << 63) - 1


def _integer(value, minimum, maximum, name):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError(f"invalid {name}")


def _wire_bytes(value):
    # 정수/문자열의 암묵 변환을 막고 buffer의 바이트를 손실 없이 복사한다.
    if value is None:
        return None
    try:
        return bytearray(memoryview(value))
    except (TypeError, ValueError) as exc:
        raise ValueError("record key/value must be nullable byteslike") from exc


def send_prepared_replay(jvm, *, bootstrap_servers, run_generation,
                         start_offset, records, on_event, request_timeout_ms,
                         delivery_timeout_ms, ack_timeout_ms,
                         close_timeout_ms) -> dict:
    """단일 토픽/파티션의 attempt→send→get→ack 순서를 유한하게 수행한다."""
    # 모든 설정 검증은 Properties와 producer 생성보다 먼저 끝낸다.
    if not isinstance(bootstrap_servers, str):
        raise ValueError("invalid bootstrap_servers")
    match = re.fullmatch(r"127\.0\.0\.1:([0-9]{1,5})", bootstrap_servers)
    if match is None or not 1 <= int(match[1]) <= 65535:
        raise ValueError("bootstrap_servers must be a single explicit loopback")
    if (not isinstance(run_generation, str)
            or re.fullmatch(r"[A-Za-z0-9_-]+", run_generation) is None):
        raise ValueError("invalid run_generation")
    topic = "shop.events.replay." + run_generation
    if len(topic) > 249:
        raise ValueError("topic exceeds Kafka name limit")
    _integer(start_offset, 0, _LONG_MAX, "start_offset")
    # Kafka request/delivery 설정은 INT, Future.get/Duration/max.block은 LONG이다.
    _integer(request_timeout_ms, 1, _INT_MAX, "request_timeout_ms")
    _integer(delivery_timeout_ms, 1, _INT_MAX, "delivery_timeout_ms")
    _integer(ack_timeout_ms, 1, _LONG_MAX, "ack_timeout_ms")
    _integer(close_timeout_ms, 1, _LONG_MAX, "close_timeout_ms")
    if delivery_timeout_ms < request_timeout_ms:
        raise ValueError("delivery_timeout_ms must cover request_timeout_ms")
    if not callable(on_event):
        raise ValueError("on_event must be callable")
    iterator = iter(records)

    properties = jvm.java.util.Properties()
    for name, value in {
        "bootstrap.servers": bootstrap_servers,
        "key.serializer": "org.apache.kafka.common.serialization.ByteArraySerializer",
        "value.serializer": "org.apache.kafka.common.serialization.ByteArraySerializer",
        "enable.idempotence": "true",
        "acks": "all",
        "max.in.flight.requests.per.connection": "1",
        "linger.ms": "0",
        "request.timeout.ms": str(request_timeout_ms),
        "delivery.timeout.ms": str(delivery_timeout_ms),
        "max.block.ms": str(ack_timeout_ms),
    }.items():
        properties.setProperty(name, value)
    producer_api = jvm.org.apache.kafka.clients.producer
    producer = producer_api.KafkaProducer(properties)
    attempt_count = ack_count = 0
    last_ack_offset = None
    primary_error = None
    callback_failed = False

    def emit(event):
        nonlocal callback_failed
        try:
            on_event(event)
        except BaseException:
            callback_failed = True
            raise

    def report_error(exc, seq, **extra):
        # 실패한 callback을 다시 호출하지 않으며 기록 실패로 원예외를 덮지 않는다.
        if not callback_failed:
            try:
                emit(dict(kind="error", seq=seq, error_type=type(exc).__name__,
                          ack_state="unknown", **extra))
            except BaseException:
                pass

    try:
        for seq, record in enumerate(iterator):
            key, value = record
            key, value = _wire_bytes(key), _wire_bytes(value)
            expected_offset = start_offset + ack_count
            _integer(expected_offset, 0, _LONG_MAX, "expected ACK offset")
            emit(dict(kind="attempt", seq=seq))
            attempt_count += 1
            try:
                # JAR의 (String,Integer,Object,Object)와 Future.get(long,TimeUnit).
                future = producer.send(producer_api.ProducerRecord(topic, 0, key, value))
                metadata = future.get(
                    ack_timeout_ms, jvm.java.util.concurrent.TimeUnit.MILLISECONDS)
                actual_topic = metadata.topic()
                partition = metadata.partition()
                offset = metadata.offset()
                _integer(partition, 0, 0, "ACK partition")
                _integer(offset, 0, _LONG_MAX, "ACK offset")
                if actual_topic != topic or offset != expected_offset:
                    raise ValueError("ACK coordinates are not contiguous in this topic")
            except BaseException as exc:
                report_error(exc, seq)
                raise
            # ACK 기록까지 성공해야 집계하고 다음 입력을 꺼낸다.
            emit(dict(kind="ack", seq=seq, topic=actual_topic,
                      partition=partition, offset=offset))
            ack_count += 1
            last_ack_offset = offset
        return dict(attempt_count=attempt_count, ack_count=ack_count,
                    last_ack_offset=last_ack_offset)
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        # 생성에 성공한 우리 producer만 닫는다. 기존 gateway는 닫지 않는다.
        try:
            producer.close(jvm.java.time.Duration.ofMillis(close_timeout_ms))
        except BaseException as exc:
            report_error(exc, attempt_count, phase="close")
            if primary_error is None:
                raise
