"""Alf가 확정한 파일 해시와 논리 레코드 번호로 이벤트 ID를 만든다."""
import hashlib
import re


def source_event_id(source_file_id: str, source_record_no: int) -> str:
    # 규약에 어긋나는 값은 정규화하지 않고 거부한다(bool은 번호가 아님).
    if not isinstance(source_file_id, str) or re.fullmatch(r"[0-9a-f]{64}", source_file_id) is None:
        raise ValueError("source_file_id must be a lowercase SHA-256 hex digest")
    if type(source_record_no) is not int or source_record_no < 1:
        raise ValueError("source_record_no must be an integer starting at 1")
    # 원본 파일의 SHA-256과 1부터 시작하는 번호를 고정 형식으로 해시한다.
    payload = f"{source_file_id}:{source_record_no}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()
