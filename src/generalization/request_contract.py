"""실행 환경 없이 G1 common_log 요청 계약만 검사한다."""
from copy import deepcopy
import re


def _fail(path, message):
    # 기존 예외 타입을 지연 참조해 모듈 순환을 피한다.
    from .contracts import ContractError
    raise ContractError(f'{path}: {message}')


def _keys(value, required, path, optional=()):
    if type(value) is not dict and not isinstance(value, dict):
        _fail(path, '객체여야 합니다')
    for key in value:
        if type(key) is not str or key not in set(required) | set(optional):
            _fail(f'{path}.{key}', '알 수 없는 키')
    for key in sorted(required):
        if key not in value:
            _fail(f'{path}.{key}', '필수 키 누락')


def _fixed(value, expected, path):
    if type(value) is not type(expected):
        _fail(path, f'{type(expected).__name__} 타입이 필요합니다')
    if type(expected) is dict:
        _keys(value, expected, path)
        for key in expected:
            _fixed(value[key], expected[key], f'{path}.{key}')
    elif type(expected) is list:
        if len(value) != len(expected):
            _fail(path, '지원 정의와 항목 수가 다릅니다')
        for index, item in enumerate(expected):
            _fixed(value[index], item, f'{path}[{index}]')
    elif value != expected:
        _fail(path, 'G1 지원 정의와 다릅니다')


def _text(value, path):
    if type(value) is not str or not value.strip():
        _fail(path, '비어 있지 않은 문자열이 필요합니다')


def validate_request_contract(mapping: dict) -> dict:
    """§17.6 요청 계약을 검사하고 입력과 독립된 사본을 돌려준다."""
    _keys(mapping, {'contract_version', 'source_id', 'log_type', 'description', 'license',
                    'input', 'fields', 'identity', 'quality', 'session', 'execution',
                    'marts', 'slack'}, '$')
    _fixed(mapping['contract_version'], 1, 'contract_version')
    _fixed(mapping['log_type'], 'request', 'log_type')
    source = mapping['source_id']
    if type(source) is not str or not re.fullmatch(r'[a-z][a-z0-9_]{1,30}', source, re.ASCII):
        _fail('source_id', '소문자 소스 식별자 형식 위반')
    if source == 'rees46':
        _fail('log_type', '기존 REES46은 event 계약입니다')
    _text(mapping['description'], 'description')
    _keys(mapping['license'], {'name', 'attribution', 'usage_note'}, 'license')
    for key, value in mapping['license'].items():
        _text(value, f'license.{key}')
    inp = mapping['input']
    _keys(inp, {'files', 'format', 'encoding', 'timezone'}, 'input')
    files = inp['files']
    if type(files) is not list or not files:
        _fail('input.files', '파일명 목록이 필요합니다')
    for index, name in enumerate(files):
        if type(name) is not str or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', name):
            _fail(f'input.files[{index}]', '경로 없는 파일명만 허용합니다')
    _fixed(inp['format'], {'type': 'text_regex', 'pattern': 'common_log'}, 'input.format')
    _fixed(inp['encoding'], 'latin-1', 'input.encoding')
    _fixed(inp['timezone'], '-04:00', 'input.timezone')
    fields = mapping['fields']
    _keys(fields, {'event_time', 'action', 'object_id', 'attributes'}, 'fields', {'actor_id'})
    for key, expected in {
        'event_time': {'from': 'timestamp', 'format': '%d/%b/%Y:%H:%M:%S %z'},
        'action': {'from': 'status'}, 'object_id': {'from': 'request_path'},
        'attributes': ['method', 'protocol', 'bytes'],
    }.items():
        _fixed(fields[key], expected, f'fields.{key}')
    if source == 'nasa_http' and 'actor_id' not in fields:
        _fail('fields.actor_id', 'NASA 식별자 해시 매핑이 필요합니다')
    if 'actor_id' in fields:
        actor = fields['actor_id']
        _keys(actor, {'from', 'pii'}, 'fields.actor_id')
        _fixed(actor['from'], 'host', 'fields.actor_id.from')
        if type(actor['pii']) is not str or actor['pii'] not in {'keep', 'hash', 'drop'}:
            _fail('fields.actor_id.pii', '지원하지 않는 PII 처리')
    _fixed(mapping['identity'], {'event_id': 'file_record'}, 'identity')
    _fixed(mapping['quality'], {
        'required': ['event_time', 'object_id'],
        'allowed': {'action': '^[1-5][0-9]{2}$'},
        'quarantine_on': ['missing_required', 'unparsable_time', 'out_of_range_time', 'disallowed_value'],
        'flag_on': [{'name': 'bytes_missing', 'when': "bytes == '-'"}],
        'block_if_quarantine_ratio_over': 0.01,
    }, 'quality')
    session = mapping['session']
    _keys(session, {'mode'}, 'session', {'key', 'gap_minutes'})
    if session['mode'] == 'inactivity':
        _fixed(session, {'mode': 'inactivity', 'key': ['actor_id'], 'gap_minutes': 30}, 'session')
        if 'actor_id' not in fields or fields['actor_id']['pii'] == 'drop':
            _fail('fields.actor_id', 'inactivity는 보존된 행위자 해시가 필요합니다')
    elif session['mode'] == 'none':
        _fixed(session, {'mode': 'none'}, 'session')
    else:
        _fail('session.mode', 'G1은 inactivity 또는 none만 지원합니다')
    _fixed(mapping['execution'], {'batch': {'enabled': True, 'partition': 'day'},
                                  'stream': {'enabled': False}}, 'execution')
    marts = mapping['marts']
    if type(marts) is not list or not marts:
        _fail('marts', '패턴 목록이 필요합니다')
    requirements = {'daily_activity': 'event_time', 'top_objects': 'object_id', 'action_ratio': 'action'}
    for index, mart in enumerate(marts):
        path = f'marts[{index}]'
        if type(mart) is not str:
            _fail(path, '문자열이 필요합니다')
        if mart == 'session_summary':
            if session['mode'] != 'inactivity':
                _fail(path, 'request session_summary는 inactivity가 필요합니다')
        elif mart not in requirements:
            _fail(path, 'request에서 지원하지 않는 패턴')
        elif requirements[mart] not in fields:
            _fail(f'fields.{requirements[mart]}', '선택한 패턴의 필수 매핑 누락')
        if mart in marts[:index]:
            _fail(path, '중복 패턴')
    _keys(mapping['slack'], {'llm_dimension_allowlist'}, 'slack')
    allow = mapping['slack']['llm_dimension_allowlist']
    if type(allow) is not list:
        _fail('slack.llm_dimension_allowlist', '목록이 필요합니다')
    for index, dimension in enumerate(allow):
        path = f'slack.llm_dimension_allowlist[{index}]'
        if type(dimension) is not str or dimension not in {'action', 'object_id', 'actor_id'} or dimension not in fields:
            _fail(path, '매핑된 차원만 허용합니다')
        if fields[dimension].get('pii') == 'keep':
            _fail(path, 'PII keep 열은 LLM 허용 목록에 넣을 수 없습니다')
        if dimension in allow[:index]:
            _fail(path, '중복 차원')
    # 실제 NASA는 계약의 선택 가능성보다 원문 호스트 보호를 우선한다.
    if source == 'nasa_http' and fields['actor_id']['pii'] != 'hash':
        _fail('fields.actor_id.pii', 'NASA 행위자는 hash만 허용합니다')
    return deepcopy(dict(mapping))
