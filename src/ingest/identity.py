"""Alf가 확정한 파일 해시와 논리 레코드 번호로 이벤트 ID를 만든다."""
import hashlib
import json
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


def natural_event_id(source_id: str, key_items: list[tuple[str, str]]) -> str:
    """원본 키의 열 순서·원문 값을 보존해 소스별 결정적 ID를 만든다.

    JSON 배열 직렬화로 구분자가 들어간 키도 충돌 없이 구별한다. 파일 위치와
    물리 행번호를 섞지 않으며 원본에 없는 키를 만들거나 숫자를 float로 바꾸지 않는다.
    """
    if not isinstance(source_id, str) or re.fullmatch(r'[a-z][a-z0-9_]{1,30}', source_id) is None:
        raise ValueError('natural_key: invalid source identifier')
    if type(key_items) is not list or not key_items:
        raise ValueError('natural_key: nonempty original key required')
    names = set()
    for item in key_items:
        if type(item) is not tuple or len(item) != 2:
            raise ValueError('natural_key: name/value pair required')
        name, value = item
        if not isinstance(name, str) or not name.strip() or name in names or not isinstance(value, str) or not value.strip():
            raise ValueError('natural_key: missing or invalid original key')
        names.add(name)
    payload = json.dumps([source_id, key_items], ensure_ascii=False, separators=(',', ':')).encode('utf-8')
    return hashlib.sha256(b'natural_key:v1:' + payload).hexdigest()
