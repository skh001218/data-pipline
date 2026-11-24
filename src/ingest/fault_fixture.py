"""고정 bronze fixture의 사본에 결정적으로 결함을 주입한다."""

from collections.abc import Iterable
from datetime import date
from hashlib import sha256
import json

from .silver import _REQUIRED_FIELDS, _event_timestamp


_FAULT_TYPES = (
    "id_retransmission",
    "missing_required_value",
    "event_time_unparseable",
    "future_timestamp",
    "negative_price",
    "storage_shuffle",
)


def inject_fault_rows(
    rows: Iterable[dict],
    *,
    seed: int,
    selection_permyriad: int,
    missing_field: str,
    future_timestamp: str,
) -> dict:
    """real 원본마다 fault_test 사본과 결함 정답 한 건을 만든다."""
    if type(seed) is not int:
        raise ValueError("seed는 정수여야 합니다")
    if type(selection_permyriad) is not int or not 0 <= selection_permyriad <= 10_000:
        raise ValueError("selection_permyriad는 0부터 10000까지의 정수여야 합니다")
    if missing_field not in _REQUIRED_FIELDS:
        raise ValueError("missing_field는 필수 원본 필드여야 합니다")
    future_day = _event_timestamp(future_timestamp).date()

    fault_rows = []
    truth = []
    retransmissions = []
    shuffle_slots = []
    for original in rows:
        if original.get("data_origin") != "real":
            raise ValueError("결함 주입 입력의 data_origin은 real이어야 합니다")
        event_id = original.get("source_event_id")
        if not isinstance(event_id, str) or not event_id:
            raise ValueError("source_event_id는 비어 있지 않은 문자열이어야 합니다")
        day = original.get("event_date")
        if isinstance(day, str):
            day = date.fromisoformat(day)
        if type(day) is not date or future_day <= day:
            raise ValueError("future_timestamp는 원본 event_date 이후 날짜여야 합니다")

        # 원본 식별자와 seed만 사용해 선정 여부와 결함 종류를 정한다.
        selection_bytes = json.dumps(
            [seed, event_id], ensure_ascii=False, separators=(",", ":"),
        ).encode("utf-8")
        digest = int(sha256(selection_bytes).hexdigest(), 16)
        type_index, selection = divmod(digest, 10_000)
        fault_type = None
        if selection < selection_permyriad:
            fault_type = _FAULT_TYPES[type_index % len(_FAULT_TYPES)]

        row = original.copy()
        row["data_origin"] = "fault_test"
        if fault_type == "id_retransmission":
            retransmissions.append(row.copy())
        elif fault_type == "missing_required_value":
            row[missing_field] = None
        elif fault_type == "event_time_unparseable":
            row["event_time"] = "INVALID"
        elif fault_type == "future_timestamp":
            row["event_time"] = future_timestamp
        elif fault_type == "negative_price":
            row["price"] = "-1.00"
        elif fault_type == "storage_shuffle":
            shuffle_slots.append((len(fault_rows), digest, row))
        fault_rows.append(row)
        truth.append({"source_event_id": event_id, "fault_type": fault_type})

    # 저장 순서만 바꾸도록 섞기 대상 슬롯에 해시 내림차순으로 다시 배치한다.
    ranked = sorted(shuffle_slots, key=lambda slot: slot[1], reverse=True)
    for (index, _, _), (_, _, row) in zip(shuffle_slots, ranked, strict=True):
        fault_rows[index] = row

    # 원본 행의 슬롯을 유지한 뒤 ID 재전송 사본을 추가한다.
    fault_rows.extend(retransmissions)
    return {"rows": fault_rows, "truth": truth}
