"""호출자가 선택·정렬한 메모리 bronze 원문을 재생 DTO로 한 행씩 연결한다.

공개 snapshot 읽기와 구간 선택은 호출자 책임이다. 이 모듈은 파일·백엔드에
접근하지 않으며 silver 전체 cleaning이나 재정렬을 수행하지 않는다.
"""

from collections.abc import Iterator
from datetime import UTC, date, datetime

from ingest.bronze_output import _BRONZE_SCHEMA, _ORIGINAL_FIELDS
from ingest.identity import source_event_id
from ingest.silver import _enrich, _is_missing
from ingest.stream_checkpoint import _int64
from ingest.stream_wire import _EVENT_TYPES


_RAW_KEYS = frozenset(_BRONZE_SCHEMA.names)
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def iter_bronze_replay_rows(rows, *, source_file_id,
                            time_range_original_us) -> Iterator[dict]:
    """공통 인자는 즉시, 원문은 소비 시 검증하여 정확한 7키 DTO를 반환한다.

    잘못된 행은 내보내지 않고 다음 입력도 소비하지 않는다. 이전에 내보낸
    DTO는 소급 취소하지 않으며 원행은 수정하거나 비우지 않는다.
    """
    # generator 밖에서 기존 검사로 빈 입력까지 원본 hash와 구간을 확인한다.
    source_event_id(source_file_id, 1)
    bounds = time_range_original_us
    if (type(bounds) is not list or len(bounds) != 2
            or not all(_int64(value) for value in bounds)
            or bounds[1] <= bounds[0]):
        raise ValueError("invalid source time range")
    start, end = bounds
    iterator = iter(rows)

    def generate():
        previous = None
        seen_ids = set()
        for raw in iterator:
            if type(raw) is not dict or raw.keys() != _RAW_KEYS:
                raise ValueError("expected exact bronze schema dict")
            if any(type(raw[name]) is not str for name in _ORIGINAL_FIELDS):
                raise ValueError("bronze original values must be strings")
            if (type(raw["source_file_id"]) is not str
                    or raw["source_file_id"] != source_file_id):
                raise ValueError("bronze source_file_id differs")
            expected_id = source_event_id(source_file_id, raw["source_record_no"])
            eid = raw["source_event_id"]
            if type(eid) is not str or eid != expected_id:
                raise ValueError("bronze source_event_id differs")

            day = raw["event_date"]
            if type(day) is str:
                try:
                    parsed_day = date.fromisoformat(day)
                except ValueError:
                    raise ValueError("invalid bronze event_date") from None
                if parsed_day.isoformat() != day:
                    raise ValueError("invalid bronze event_date")
                day = parsed_day
            elif type(day) is not date:
                raise ValueError("invalid bronze event_date")

            # 기존 UTC·필수값·날짜·event_type 검사와 canonical key 생성만 쓴다.
            enriched, reason = _enrich(raw.copy(), day, allowed=_EVENT_TYPES)
            if reason is not None:
                raise ValueError("bronze enrichment rejected: " + reason)
            session_key = enriched.get("session_key")
            if not isinstance(session_key, str) or not session_key:
                raise ValueError("bronze canonical session_key unavailable")
            delta = enriched["event_ts_utc"] - _EPOCH
            original_us = ((delta.days * 86_400 + delta.seconds) * 1_000_000
                           + delta.microseconds)
            key = original_us, eid
            if (not _int64(original_us) or not start <= original_us < end
                    or eid in seen_ids
                    or (previous is not None and key <= previous)):
                raise ValueError("bronze row outside range, duplicate or unordered")
            previous = key
            seen_ids.add(eid)
            # 새 정규화 없이 결측 category만 null로 보내고 가격 원문을 보존한다.
            yield {
                "event_id": eid,
                "session_key": session_key,
                "original_event_ts": raw["event_time"],
                "original_us": original_us,
                "event_type": raw["event_type"],
                "category_id": (None if _is_missing(raw["category_id"])
                                else raw["category_id"]),
                "price": raw["price"],
            }

    return generate()
