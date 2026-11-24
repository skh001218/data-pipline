"""기획 §9.4의 단일 topic/partition 캡처구간과 전송 ACK 청크 대조. 외부 I/O는 없다.

호출자는 세대/topic/partition을 이미 고정한 뒤 좌표의 offset만 전달한다.
전체 구간의 분류는 정확히 한 번이어야 하며 ACK manifest는 별도로 비교한다.
ACK 미기록을 producer 원인이나 broker 유실로 추정하지 않는다.
"""
from ingest.stream_checkpoint import _int64


def validate_captured_offsets(*, start_offset, end_offset_exclusive,
                              classified_offsets, acknowledged_offsets):
    """유한 [start,end)의 완전 분류를 확인하고 ACK 이벤트 수와 고유 기록 수를 분리한다."""
    if (not _int64(start_offset) or not _int64(end_offset_exclusive)
            or end_offset_exclusive < start_offset):
        raise ValueError('invalid captured offset interval')
    classified = set()
    for offset in classified_offsets:
        if (not _int64(offset) or not start_offset <= offset < end_offset_exclusive
                or offset in classified):
            raise ValueError('invalid or repeated classified offset')
        classified.add(offset)
    # 구간 전체를 range/list로 만들지 않는다. 범위 안 고유 수가 길이와 같으면 완전하다.
    captured_count = end_offset_exclusive - start_offset
    if len(classified) != captured_count:
        raise ValueError('classified offsets do not cover captured interval')
    acked = set()
    ack_events = 0
    for offset in acknowledged_offsets:
        if not _int64(offset) or not start_offset <= offset < end_offset_exclusive:
            raise ValueError('acknowledged offset outside captured interval')
        # 같은 ACK 좌표가 반복돼도 원 manifest 이벤트 수는 버리지 않는다.
        ack_events += 1
        acked.add(offset)
    return dict(captured_record_count=captured_count,
                classified_record_count=len(classified), ack_event_count=ack_events,
                acked_record_count=len(acked), stored_without_ack=len(classified - acked))
