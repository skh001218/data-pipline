"""원본을 바꾸지 않고 한 물리 줄씩 요청 공통 모델을 만든다."""
from datetime import datetime, timedelta, timezone
import gzip
from hashlib import sha256
from pathlib import Path
import re
import zlib

from ingest.identity import source_event_id
from .request_contract import validate_request_contract


_LINE = re.compile(
    r'(?P<host>\S+) (?P<ident>\S+) (?P<authuser>\S+) '
    r'\[(?P<timestamp>[^\]]+)\] "(?P<request>[^"\r\n]*)" '
    r'(?P<status>[0-9]{3}) (?P<bytes>[0-9]+|-)'
)
_TIME = re.compile(
    r'([0-9]{2})/([A-Za-z]{3})/([0-9]{4}):([0-9]{2}):([0-9]{2}):([0-9]{2}) ([+-][0-9]{4})'
)
_MONTHS = {name: index for index, name in enumerate(
    ('Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'), 1)}


def source_sha256(path) -> str:
    """압축을 풀지 않은 원본 바이트를 고정 크기로 해시한다."""
    digest = sha256()
    try:
        with Path(path).open('rb') as source:
            for chunk in iter(lambda: source.read(1024 * 1024), b''):
                digest.update(chunk)
    except OSError:
        raise OSError('input: 원본 파일 SHA256 읽기 실패') from None
    return digest.hexdigest()


def _utc_time(value, offset):
    parts = _TIME.fullmatch(value)
    if parts is None or parts[7] != offset.replace(':', ''):
        return None
    try:
        zone = timezone(timedelta(minutes=(int(parts[7][1:3]) * 60 + int(parts[7][3:])) *
                                  (-1 if parts[7][0] == '-' else 1)))
        return datetime(int(parts[3]), _MONTHS[parts[2]], int(parts[1]), int(parts[4]),
                        int(parts[5]), int(parts[6]), tzinfo=zone).astimezone(timezone.utc)
    except (ValueError, KeyError, OverflowError):
        return None


def _bound(value, name):
    if value is not None and (not isinstance(value, datetime) or value.tzinfo is None or
                              value.utcoffset() is None):
        raise ValueError(f'{name}: 시간대가 있는 datetime이 필요합니다')
    return value.astimezone(timezone.utc) if value is not None else None


def _record(raw, number, file_sha, contract, start, end):
    event_id = source_event_id(file_sha, number)
    result = {'accepted': False, 'record_no': number, 'event_id': event_id,
              'bronze': None, 'common': None, 'reason': None}
    match = _LINE.fullmatch(raw.rstrip('\r\n'))
    if match is None:
        result['reason'] = 'missing_required'
        return result
    bronze = match.groupdict()
    # 원문은 private bronze에만 보존하며 공통 속성에는 승인된 세 열만 넣는다.
    bronze['raw_line'] = raw
    request = bronze['request'].split()
    if len(request) > 3:
        result['reason'] = 'missing_required'
        return result
    bronze['method'] = request[0] if request else None
    bronze['request_path'] = request[1] if len(request) >= 2 else None
    bronze['protocol'] = request[2] if len(request) == 3 else None
    if not bronze['timestamp'] or not bronze['request_path']:
        result['reason'] = 'missing_required'
        return result
    timestamp = _utc_time(bronze['timestamp'], contract['input']['timezone'])
    if timestamp is None:
        result['reason'] = 'unparsable_time'
        return result
    # 외부에서 명시한 반열린 구간만 적용하며 월별 범위는 추측하지 않는다.
    if (start is not None and timestamp < start) or (end is not None and timestamp >= end):
        result['reason'] = 'out_of_range_time'
        return result
    if re.fullmatch(contract['quality']['allowed']['action'], bronze['status']) is None:
        result['reason'] = 'disallowed_value'
        return result
    actor = contract['fields'].get('actor_id')
    actor_hash = (sha256(bronze['host'].encode(contract['input']['encoding'])).hexdigest()
                  if actor and actor['pii'] == 'hash' else None)
    common = {
        'source_id': contract['source_id'], 'event_id': event_id,
        'event_ts_utc': timestamp, 'event_date': timestamp.date(),
        'actor_id': actor_hash, 'session_key': None, 'action': bronze['status'],
        'object_id': bronze['request_path'], 'amount': None, 'quantity': None,
        'attributes': {key: bronze[key] for key in contract['fields']['attributes']},
        'quality_flags': ['bytes_missing'] if bronze['bytes'] == '-' else [],
        'data_origin': 'real',
    }
    result.update(accepted=True, bronze=bronze, common=common)
    return result


def iter_request_records(path, contract, *, utc_start=None, utc_end=None):
    """plain/gzip latin-1을 읽는다. EOF·CRC 실패면 반복 전체가 실패한다.

    소비자는 반복이 정상 종료된 후에만 게시할 수 있다. rejected는 이 반환값
    하나가 격리 1건이며 bronze와 common은 비워 중복 계수를 방지한다.
    """
    checked = validate_request_contract(contract)
    # keep 지원 여부와 무관하게 원문 호스트를 공통 모델에 내보내지 않는다.
    actor = checked['fields'].get('actor_id')
    if actor and actor['pii'] == 'keep':
        from .contracts import ContractError
        raise ContractError('fields.actor_id.pii: 요청 리더는 hash 또는 drop만 지원합니다')
    start, end = _bound(utc_start, 'utc_start'), _bound(utc_end, 'utc_end')
    if start is not None and end is not None and start >= end:
        raise ValueError('utc_end: utc_start보다 커야 합니다')
    file_sha = source_sha256(path)
    try:
        with Path(path).open('rb') as probe:
            compressed = probe.read(2) == b'\x1f\x8b' or Path(path).suffix == '.gz'
        opener = gzip.open if compressed else open
        with opener(path, 'rt', encoding=checked['input']['encoding'], newline='') as source:
            for number, raw in enumerate(source, 1):
                yield _record(raw, number, file_sha, checked, start, end)
    except (OSError, EOFError, UnicodeError, zlib.error):
        # 라이브러리 오류의 파일명·원문 조각이 예외로 유출되지 않게 한다.
        raise OSError('input: 원본 읽기 또는 gzip 무결성 검증 실패; 전체 실행 실패') from None
