"""압축 리더가 제공한 스트림에 논리 CSV 레코드 번호와 이벤트 ID를 부여한다."""
from collections.abc import Generator
import csv
from dataclasses import dataclass
import io

from ingest.identity import source_event_id


_HEADER = (
    "event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session"
).split(",")


@dataclass
class CSVRecord:
    """원본 파일 식별자, 논리 레코드 번호, 이벤트 ID와 원본 필드 문자열."""

    source_file_id: str
    source_record_no: int
    source_event_id: str
    fields: list[str]


def iter_csv_records(
    stream: io.RawIOBase, source_file_id: str
) -> Generator[CSVRecord, None, None]:
    """검증 리더가 연 바이너리 스트림에서 논리 레코드를 순차적으로 반환한다.

    파일 ID는 호출 즉시 검사한다. 헤더와 데이터는 순회할 때 검사하며 열 개수가
    다른 행의 필드도 그대로 반환한다. 디코딩·CSV·입력 읽기 오류는 전파한다.
    스트림 소유권은 호출자에게 있다. 순회는 압축 리더 context 안에서 끝내고,
    중단할 때도 그 안에서 iterator를 close하여 래퍼를 분리한다.
    """
    # 첫 논리 번호로 승인된 함수의 파일 ID 검증을 순회 전에 재사용한다.
    source_event_id(source_file_id, 1)
    return _read_records(stream, source_file_id)


def _read_records(
    stream: io.RawIOBase, source_file_id: str
) -> Generator[CSVRecord, None, None]:
    buffered = io.BufferedReader(stream)
    try:
        # 따옴표 안의 CRLF를 원본 필드 문자열에 보존한다.
        text = io.TextIOWrapper(buffered, encoding="utf-8", errors="strict", newline="")
        try:
            rows = csv.reader(text, strict=True)
            if next(rows, None) != _HEADER:
                raise ValueError("CSV header does not match the expected column names and order")
            # 헤더를 제외한 논리 레코드마다 승인된 식별자 함수를 적용한다.
            for record_no, fields in enumerate(rows, start=1):
                yield CSVRecord(
                    source_file_id, record_no, source_event_id(source_file_id, record_no), fields
                )
        finally:
            # 호출자가 소유한 바이너리 스트림을 닫지 않고 래퍼만 분리한다.
            text.detach()
    finally:
        buffered.detach()
