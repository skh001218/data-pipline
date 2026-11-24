"""명시한 정수 시각으로 재생 시각과 wire 바이트만 준비한다."""

import json
import re

from ingest.stream_checkpoint import _int64
from ingest.stream_wire import _EVENT_ID, _EVENT_TYPES, _ORIGINAL_TIME, _utc_us


def replay_event_us(*, T0_us, t0_us, original_us, num, den) -> int:
    """일정에도 사용할 동일한 정수 floor 산식으로 재생 시각을 반환한다."""
    if not all(_int64(value) for value in (T0_us, t0_us, original_us)):
        raise ValueError("replay timestamps must be nonnegative int64")
    if any(type(value) is not int or value <= 0 for value in (num, den)):
        raise ValueError("replay speed must be positive Python integers")
    if original_us < t0_us:
        raise ValueError("original_us precedes t0_us")
    # 중간 곱은 Python 정수로 유지하며 최종 시각만 int64 범위를 검사한다.
    result = T0_us + (original_us - t0_us) * den // num
    if not _int64(result):
        raise ValueError("replay timestamp exceeds int64")
    return result


def _format_utc_us(value):
    """epoch 마이크로초를 정수 역달력으로 바꾸고 나머지 여섯 자리를 보존한다."""
    if not _int64(value):
        raise ValueError("wire timestamp must be nonnegative int64")
    days, remainder = divmod(value, 86_400_000_000)
    # 3월부터 시작하는 400년 주기로 그레고리력 날짜를 복원한다.
    shifted_days = days + 719468
    era, day_of_era = divmod(shifted_days, 146097)
    year_of_era = (day_of_era - day_of_era // 1460
                   + day_of_era // 36524 - day_of_era // 146096) // 365
    year = era * 400 + year_of_era
    day_of_year = day_of_era - (365 * year_of_era + year_of_era // 4
                               - year_of_era // 100)
    march_month = (5 * day_of_year + 2) // 153
    day = day_of_year - (153 * march_month + 2) // 5 + 1
    month = march_month + (3 if march_month < 10 else -9)
    year += month <= 2
    if not 1 <= year <= 9999:
        raise ValueError("wire timestamp exceeds four-digit calendar range")
    hour, remainder = divmod(remainder, 3_600_000_000)
    minute, remainder = divmod(remainder, 60_000_000)
    second, microsecond = divmod(remainder, 1_000_000)
    return (f"{year:04d}-{month:02d}-{day:02d}T{hour:02d}:{minute:02d}:"
            f"{second:02d}.{microsecond:06d}Z")


def encode_replay_record(*, event_id, run_generation, session_key,
                         original_event_ts, original_us, T0_us, t0_us,
                         num, den, sent_at_us, replay_batch_id, event_type,
                         category_id, price) -> tuple[bytes, bytes]:
    """원문을 보존한 정확한 9키 JSON과 canonical key를 UTF-8로 반환한다."""
    event_us = replay_event_us(T0_us=T0_us, t0_us=t0_us,
                              original_us=original_us, num=num, den=den)
    # 기존 wire 파서의 형식·달력 검증을 재사용하며 다른 원문 시각을 채택하지 않는다.
    if _utc_us(original_event_ts, _ORIGINAL_TIME, fractional=False) != original_us:
        raise ValueError("original timestamp does not match original_us")
    if not isinstance(event_id, str) or _EVENT_ID.fullmatch(event_id) is None:
        raise ValueError("invalid event_id")
    if (not isinstance(run_generation, str)
            or re.fullmatch(r"[A-Za-z0-9_-]+", run_generation) is None):
        raise ValueError("invalid run_generation")
    if not isinstance(session_key, str) or not session_key:
        raise ValueError("session_key must be a nonempty str")
    if not isinstance(replay_batch_id, str) or not replay_batch_id:
        raise ValueError("replay_batch_id must be a nonempty str")
    if not isinstance(event_type, str) or event_type not in _EVENT_TYPES:
        raise ValueError("invalid event_type")
    if category_id is not None and not isinstance(category_id, str):
        raise ValueError("category_id must be str or None")
    if price is not None and not isinstance(price, str):
        raise ValueError("price must be str or None")
    # 결측 category만 null로 표현하며 그 밖의 문자열은 공백까지 그대로 둔다.
    category = None if category_id is None or not category_id.strip() else category_id
    payload = {
        "event_id": event_id,
        "run_generation": run_generation,
        "event_ts": _format_utc_us(event_us),
        "original_event_ts": original_event_ts,
        "sent_at": _format_utc_us(sent_at_us),
        "replay_batch_id": replay_batch_id,
        "event_type": event_type,
        "category_id": category,
        "price": price,
    }
    return (session_key.encode("utf-8"),
            json.dumps(payload, ensure_ascii=False, allow_nan=False,
                       separators=(",", ":")).encode("utf-8"))
