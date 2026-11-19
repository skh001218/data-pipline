"""기획서 6.1a의 bronze 레코드별 분할 판정."""

import re
from dataclasses import dataclass
from datetime import date, datetime

from ingest.records import CSVRecord


_EVENT_TIME = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2} UTC")


@dataclass(frozen=True)
class BronzeClassification:
    """원본 레코드 참조와 분할 대상, 날짜 또는 격리 사유를 담는다."""

    record: CSVRecord
    event_date: date | None
    reason_code: str | None
    dataset: str
    partition: str


def classify_bronze_record(record: CSVRecord) -> BronzeClassification:
    """원본 필드와 식별자를 그대로 두고 bronze 분할 대상을 판정한다."""
    # 필드 수를 먼저 확인하고 정확히 9개일 때만 첫 필드에 접근한다.
    if len(record.fields) != 9:
        reason_code = "column_count_mismatch"
    elif (event_time := record.fields[0]) == "":
        reason_code = "event_time_missing"
    elif _EVENT_TIME.fullmatch(event_time) is None:
        reason_code = "event_time_unparseable"
    else:
        # UTC 표기가 확인된 값은 실제 달력과 시각을 검사한 뒤 날짜만 사용한다.
        try:
            event_date = datetime.fromisoformat(event_time.removesuffix(" UTC")).date()
        except ValueError:
            reason_code = "event_time_unparseable"
        else:
            return BronzeClassification(
                record=record,
                event_date=event_date,
                reason_code=None,
                dataset="bronze_real",
                partition=f"event_date={event_date.isoformat()}",
            )

    return BronzeClassification(
        record=record,
        event_date=None,
        reason_code=reason_code,
        dataset="quarantine_bronze_split",
        partition=f"source_file_id={record.source_file_id}",
    )
