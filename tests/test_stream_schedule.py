"""실제 시계·대기·SDK 없이 정상 interval 게이트의 연결 계약만 검증한다."""
import inspect

import pytest

from ingest.stream_capture import validate_captured_offsets
from ingest.stream_producer import send_prepared_replay
from ingest.stream_wire import parse_kafka_record
from test_stream_producer import GEN, TOPIC, StrictJVM

I64_MAX = (1 << 63) - 1


def entrypoint():
    # 부모 RED와 같은 공개 경로다. 기존 시험은 수집하지 않는다.
    from ingest.stream_schedule import iter_interval_replay
    return iter_interval_replay


def row(second=1, **changes):
    # 이미 canonical key가 있는 DTO이며 원본 읽기나 필드 재조합은 없다.
    result = dict(event_id="a" * 64, session_key=" 사용자 |세션:α / ",
                  original_event_ts=f"1970-01-01 00:00:{second:02d} UTC",
                  original_us=second * 1_000_000, event_type="view",
                  category_id="  카테고리 | α  ", price=" +001.2300 ")
    return result | changes


class Rows:
    """iter 호출과 행 소비를 따로 기록하는 유한 단일 순회 입력."""
    def __init__(self, values):
        self.values = iter(values)
        self.iter_calls = self.pulled = 0

    def __iter__(self):
        self.iter_calls += 1
        return self

    def __next__(self):
        result = next(self.values)
        self.pulled += 1
        return result


def schedule(rows, trace, *, times=(100_666_666, 101_333_333), **changes):
    observed = iter(times)

    def wait(deadline):
        trace.append(("wait", deadline))

    def clock():
        value = next(observed)
        trace.append(("clock", value))
        return value

    arguments = dict(run_generation=GEN, T0_us=100_000_000, t0_us=1_000_000,
                     num=3, den=2, replay_batch_id="batch-0",
                     wait_until_us=wait, clock_us=clock)
    return entrypoint()(rows, **(arguments | changes))


def parse(record, offset=41):
    assert type(record) is tuple and len(record) == 2
    assert all(type(value) is bytes for value in record)
    key, value = record
    parsed = parse_kafka_record(topic=TOPIC, partition=0, offset=offset,
                                key=key, value=value, kafka_timestamp_ms=123_000,
                                expected_generation=GEN)
    assert parsed.bad is False
    return parsed


def test_required_api_and_call_time_does_not_consume_or_wait():
    parameters = inspect.signature(entrypoint()).parameters
    assert list(parameters) == ("rows run_generation T0_us t0_us num den "
                                "replay_batch_id wait_until_us clock_us").split()
    assert parameters["rows"].kind == inspect.Parameter.POSITIONAL_OR_KEYWORD
    assert all(p.default is inspect.Parameter.empty for p in parameters.values())
    assert all(p.kind == inspect.Parameter.KEYWORD_ONLY
               for name, p in parameters.items() if name != "rows")
    rows, trace = Rows((row(), row(2))), []
    result = schedule(rows, trace)
    assert iter(result) is result
    assert rows.iter_calls == 1 and rows.pulled == 0 and trace == []


def test_invalid_common_configuration_fails_at_call_time():
    # 첫 next까지 검증을 미루면 SDK 생성 뒤에 잘못된 설정을 발견하게 된다.
    invalid = [dict(run_generation=v) for v in ("", "한글", "a.b", "a\n", "a" * 232)]
    invalid += [dict(replay_batch_id=v) for v in ("", None, 3)]
    invalid += [dict(wait_until_us=None), dict(clock_us=False)]
    for field in ("T0_us", "t0_us"):
        invalid += [{field: v} for v in (True, -1, 1.0, I64_MAX + 1)]
    for field in ("num", "den"):
        invalid += [{field: v} for v in (False, 0, -1, 1.0)]
    for change in invalid:
        rows, trace = Rows((row(),)), []
        with pytest.raises((ValueError, TypeError, OverflowError)):
            schedule(rows, trace, **change)
        assert rows.pulled == 0 and trace == []
    with pytest.raises(TypeError):
        schedule(None, [])


def test_two_rows_floor_wait_clock_yield_and_raw_wire_preservation():
    originals = (row(2), row(3, event_id="b" * 64, category_id=None, price=None))
    rows, trace = Rows(originals), []
    iterator = schedule(rows, trace)
    for index, planned in enumerate((100_666_666, 101_333_333)):
        record = next(iterator)
        trace.append(("yield", index))
        assert rows.pulled == index + 1
        assert trace[-3:] == [("wait", planned), ("clock", planned), ("yield", index)]
        parsed = parse(record, 41 + index)
        assert parsed.event_ts_us == parsed.sent_at_us == planned
        assert parsed.raw_key == originals[index]["session_key"].encode("utf-8")
        for field in ("event_id", "original_event_ts", "event_type", "category_id", "price"):
            assert parsed.payload[field] == originals[index][field]
        assert parsed.payload["replay_batch_id"] == "batch-0"
    with pytest.raises(StopIteration):
        next(iterator)
    assert len(trace) == 6


def test_same_time_late_clock_and_unsorted_rows_keep_original_plan():
    # 늦은 관측 시각으로 계획을 재설정하거나 입력을 정렬하지 않는다.
    rows, trace = Rows((row(3), row(3), row(2))), []
    iterator = schedule(rows, trace, times=(200_000_000, 300_000_000, 400_000_000))
    actual = [parse(next(iterator), 41 + index) for index in range(3)]
    assert [p.event_ts_us for p in actual] == [101_333_333, 101_333_333, 100_666_666]
    assert [p.sent_at_us for p in actual] == [200_000_000, 300_000_000, 400_000_000]
    assert [call for call in trace if call[0] == "wait"] == [
        ("wait", 101_333_333), ("wait", 101_333_333), ("wait", 100_666_666)]


def test_invalid_row_fails_before_callbacks_and_next_row():
    missing = row()
    del missing["price"]
    invalid = [None, list(row().items()), missing, row(extra=None),
               row(event_id="A" * 64), row(session_key=""),
               row(original_event_ts="1970-02-30 00:00:01 UTC"),
               row(original_us=1_000_001), row(original_us=True), row(0),
               row(event_type="unknown"), row(category_id=3), row(price=125)]
    for bad in invalid:
        rows, trace = Rows((bad, row(2))), []
        iterator = schedule(rows, trace)
        with pytest.raises((ValueError, TypeError, OverflowError)):
            next(iterator)
        assert rows.pulled == 1 and trace == []
    # int64 초과 및 wire 달력 범위 밖 변환도 대기보다 먼저 거부한다.
    for change in (dict(T0_us=I64_MAX), dict(T0_us=253_402_300_800_000_000)):
        rows, trace = Rows((row(2), row(3))), []
        iterator = schedule(rows, trace, **change)
        with pytest.raises((ValueError, TypeError, OverflowError)):
            next(iterator)
        assert rows.pulled == 1 and trace == []


@pytest.mark.parametrize("observed", [99_999_999, True, -1, 100_000_000.0, I64_MAX + 1])
def test_invalid_clock_never_yields_or_consumes_next(observed):
    rows, trace = Rows((row(), row(2))), []
    iterator = schedule(rows, trace, times=(observed,))
    with pytest.raises((ValueError, TypeError, OverflowError)):
        next(iterator)
    assert trace == [("wait", 100_000_000), ("clock", observed)]
    assert rows.pulled == 1
    with pytest.raises(StopIteration):
        next(iterator)
    assert rows.pulled == 1 and len(trace) == 2


@pytest.mark.parametrize("stage", ["wait", "clock"])
def test_callback_exception_identity_and_no_retry(stage):
    rows, trace = Rows((row(), row(2))), []
    failure = RuntimeError("합성 callback 실패")

    def wait(deadline):
        trace.append(("wait", deadline))
        if stage == "wait":
            raise failure

    def clock():
        trace.append(("clock",))
        raise failure

    iterator = schedule(rows, trace, wait_until_us=wait, clock_us=clock)
    with pytest.raises(RuntimeError) as caught:
        next(iterator)
    assert caught.value is failure and rows.pulled == 1
    assert trace == ([("wait", 100_000_000)] if stage == "wait" else
                     [("wait", 100_000_000), ("clock",)])
    with pytest.raises(StopIteration):
        next(iterator)
    assert rows.pulled == 1


def test_wait_mutating_original_row_cannot_change_snapshot():
    original, trace = row(2), []
    before = original.copy()

    def wait(deadline):
        trace.append(("wait", deadline))
        original.clear()
        original.update(row(3, event_id="b" * 64, session_key="다른키", price="999"))

    iterator = schedule(Rows((original,)), trace, times=(100_666_667,), wait_until_us=wait)
    parsed = parse(next(iterator))
    assert parsed.event_ts_us == 100_666_666 and parsed.sent_at_us == 100_666_667
    assert parsed.raw_key == before["session_key"].encode("utf-8")
    for field in ("event_id", "original_event_ts", "event_type", "category_id", "price"):
        assert parsed.payload[field] == before[field]


def send(jvm, iterator, events):
    # 기존 helper는 StrictJVM만 사용한다. sender/capture/parser는 실제 함수다.
    jvm.expected_ack_timeout, jvm.expected_close_timeout = 37, 43
    return send_prepared_replay(
        jvm, bootstrap_servers="127.0.0.1:19092", run_generation=GEN,
        start_offset=41, records=iterator, on_event=events.append,
        request_timeout_ms=17, delivery_timeout_ms=29,
        ack_timeout_ms=37, close_timeout_ms=43)


def test_scheduled_bytes_real_sender_parser_capture_with_synthetic_ack():
    # ACK는 합성 SDK 응답이며 실제 Kafka 성공의 증거가 아니다.
    rows, trace, events, jvm = Rows((row(2), row(3))), [], [], StrictJVM()
    result = send(jvm, schedule(rows, trace), events)
    assert result == dict(attempt_count=2, ack_count=2, last_ack_offset=42)
    parsed = [parse((bytes(record[2]), bytes(record[3])), 41 + index)
              for index, record in enumerate(jvm.sent)]
    assert [p.event_ts_us for p in parsed] == [100_666_666, 101_333_333]
    assert rows.pulled == 2 and len(trace) == 4
    gate = validate_captured_offsets(
        start_offset=41, end_offset_exclusive=43,
        classified_offsets=(p.offset for p in parsed),
        acknowledged_offsets=(e["offset"] for e in events if e["kind"] == "ack"))
    assert gate == dict(captured_record_count=2, classified_record_count=2,
                        ack_event_count=2, acked_record_count=2, stored_without_ack=0)


@pytest.mark.parametrize("fail_at", ["send", "get"])
def test_first_sdk_failure_stops_before_second_row_wait_clock_send(fail_at):
    failure = TimeoutError("합성 SDK 실패")
    jvm = StrictJVM(failure=failure, fail_at=fail_at)
    rows, trace, events = Rows((row(2), row(3))), [], []
    with pytest.raises(TimeoutError) as caught:
        send(jvm, schedule(rows, trace), events)
    assert caught.value is failure
    assert rows.pulled == 1 and len(jvm.sent) == 1
    assert trace == [("wait", 100_666_666), ("clock", 100_666_666)]
    assert [e["kind"] for e in events] == ["attempt", "error"]
    calls = [call[0] for call in jvm.trace]
    assert calls.count("send") == 1 and calls.count("close") == 1
    assert calls.count("get") == (0 if fail_at == "send" else 1)
