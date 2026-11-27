"""부모가 디스크 정렬한 공통 행을 상수 상태로 세션화한다."""
from datetime import datetime, timedelta
from hashlib import sha256
import re

from .request_contract import validate_request_contract


def assign_inactivity_sessions(sorted_rows, contract):
    """(actor_id, event_ts_utc, event_id) 오름차순을 강제하고 사본을 반환한다."""
    checked = validate_request_contract(contract)
    if checked['session']['mode'] != 'inactivity':
        from .contracts import ContractError
        raise ContractError('session.mode: inactivity가 필요합니다')
    previous = None
    session_key = None
    gap = timedelta(minutes=checked['session']['gap_minutes'])
    for row in sorted_rows:
        actor, timestamp, event = (row.get(key) for key in ('actor_id', 'event_ts_utc', 'event_id'))
        if (type(actor) is not str or re.fullmatch(r'[0-9a-f]{64}', actor) is None or
                type(event) is not str or re.fullmatch(r'[0-9a-f]{64}', event) is None or
                not isinstance(timestamp, datetime) or timestamp.tzinfo is None or
                timestamp.utcoffset() is None):
            raise ValueError('sorted_rows: 행위자 해시·UTC 시각·이벤트 ID가 필요합니다')
        key = (actor, timestamp, event)
        if previous is not None and key < previous:
            raise ValueError('sorted_rows: actor_id,event_ts_utc,event_id 오름차순 위반')
        if previous is None or actor != previous[0] or timestamp - previous[1] >= gap:
            session_key = sha256(f'{checked["source_id"]}:{actor}:{event}'.encode('utf-8')).hexdigest()
        previous = key
        yield dict(row, session_key=session_key)
