"""환경 접근 없이 G0 REES46 계약 검증과 기존 silver 선택 SQL을 제공한다."""
from __future__ import annotations

from copy import deepcopy
from pathlib import Path
from hashlib import sha256
import re

import yaml


class ContractError(ValueError):
    """실패한 계약 키 경로를 포함하는 검증 오류."""


class SourceContract(dict):
    """검증 키와 분리한 원본 파일 SHA256을 보유한다."""

    contract_sha256: str


_IDENTIFIER = re.compile(r'[a-z_][a-z0-9_]{0,62}', re.ASCII)
_SOURCE_ID = re.compile(r'[a-z][a-z0-9_]{1,30}', re.ASCII)
_MARTS = ('mart_daily_kpi', 'mart_funnel_reach', 'mart_funnel_ordered')
_FIELDS = {
    'event_time': {'from': 'event_ts_utc'},
    'actor_id': {'from': 'user_id', 'pii': 'keep'},
    'action': {'from': 'event_type'},
    'object_id': {'from': 'product_id'},
    'session_key': {'from': 'session_key'},
    'attributes': ['category_id', 'price'],
}
_QUALITY = {
    'required': ['event_time', 'event_type', 'product_id', 'user_id', 'user_session'],
    'allowed': {'action': '^(view|cart|purchase)$'},
    'quarantine_on': ['missing_required_value', 'event_time_unparseable', 'outside_day',
                      'event_type_not_allowed'],
    'flag_on': [
        {'name': 'price_missing', 'when': 'empty_price_raw'},
        {'name': 'price_unparseable', 'when': 'non_decimal_or_nonfinite_price_raw'},
        {'name': 'price_nonpositive', 'when': 'price_lte_zero'},
        {'name': 'price_extreme', 'when': 'above_existing_configured_threshold'},
        {'name': 'content_duplicate_suspect', 'when': 'duplicate_original_content'},
    ],
    'block_if_quarantine_ratio_over': 0.01,
}


def _fail(path: str, message: str) -> None:
    raise ContractError(f'{path}: {message}')


def _keys(value: object, keys: set[str], path: str) -> None:
    """모든 중첩 객체의 필수 키와 알 수 없는 키를 먼저 검사한다."""
    if not isinstance(value, dict):
        _fail(path, '객체여야 합니다')
    for key in value:
        if type(key) is not str or key not in keys:
            _fail(f'{path}.{key}', '알 수 없는 키')
    for key in sorted(keys):
        if key not in value:
            _fail(f'{path}.{key}', '필수 키 누락')


def _fixed(value: object, expected: object, path: str) -> None:
    """G0 기존 의미와 타입을 고정하며 bool을 int로 허용하지 않는다."""
    if type(value) is not type(expected):
        _fail(path, f'{type(expected).__name__} 타입이 필요합니다')
    if type(expected) is dict:
        _keys(value, set(expected), path)
        for key, child in expected.items():
            _fixed(value[key], child, f'{path}.{key}')
    elif type(expected) is list:
        if len(value) != len(expected):
            _fail(path, 'G0 기존 정의와 항목 수가 다릅니다')
        for index, child in enumerate(expected):
            _fixed(value[index], child, f'{path}[{index}]')
    elif value != expected:
        _fail(path, 'G0 기존 호환 정의만 지원합니다')


def _text(value: object, path: str) -> None:
    if type(value) is not str or not value.strip():
        _fail(path, '비어 있지 않은 문자열이 필요합니다')


def validate_contract(mapping: dict) -> dict:
    """기존 마트 3종 호환 계약만 허용하고 독립된 사본을 반환한다.

    품질 정의는 기존 silver 동작의 선언이며 여기서 정제를 재실행하지 않는다.
    G1 형식 리더, 7개 범용 패턴 및 실시간 실행은 구현하지 않는다.
    """
    if isinstance(mapping, dict) and mapping.get('log_type') == 'transaction':
        from .transaction_contract import validate_transaction_contract
        return validate_transaction_contract(mapping)
    if isinstance(mapping, dict) and mapping.get('log_type') == 'request':
        from .request_contract import validate_request_contract
        return validate_request_contract(mapping)
    _keys(mapping, {'contract_version', 'source_id', 'log_type', 'description', 'license',
                    'input', 'fields', 'identity', 'quality', 'session', 'execution',
                    'marts', 'slack'} | ({'funnel'} if isinstance(mapping, dict) and 'funnel' in mapping else set()), '$')
    _fixed(mapping['contract_version'], 1, 'contract_version')
    source_id = mapping['source_id']
    if type(source_id) is not str or _SOURCE_ID.fullmatch(source_id) is None:
        _fail('source_id', '소문자 소스 식별자 형식 위반')
    _fixed(source_id, 'rees46', 'source_id')
    _fixed(mapping['log_type'], 'event', 'log_type')
    _text(mapping['description'], 'description')
    _keys(mapping['license'], {'name', 'attribution', 'usage_note'}, 'license')
    for key, value in mapping['license'].items():
        _text(value, f'license.{key}')
    # 입력 파일명만 정의하며 디렉터리·URI·환경 및 접속 설정은 허용하지 않는다.
    _fixed(mapping['input'], {'files': ['2019-Oct.csv'], 'format': {'type': 'csv'},
                              'encoding': 'utf-8', 'timezone': 'UTC'}, 'input')
    # 기존 식별자를 보존한다. keep인 식별자를 LLM 허용 목록에 넣을 수 없다.
    _keys(mapping['slack'], {'llm_dimension_allowlist'}, 'slack')
    _fixed(mapping['slack']['llm_dimension_allowlist'], [], 'slack.llm_dimension_allowlist')
    _fixed(mapping['fields'], _FIELDS, 'fields')
    _fixed(mapping['identity'], {'event_id': 'file_record'}, 'identity')
    _fixed(mapping['quality'], _QUALITY, 'quality')
    _fixed(mapping['session'], {'mode': 'provided', 'key': ['session_key']}, 'session')
    _fixed(mapping['execution'], {'batch': {'enabled': True, 'partition': 'day'},
                                  'stream': {'enabled': False}}, 'execution')
    marts = mapping['marts']
    if type(marts) is not list or not marts:
        _fail('marts', '기존 호환 템플릿 선택자 목록이 필요합니다')
    for index, mart in enumerate(marts):
        if type(mart) is not str or mart not in _MARTS:
            _fail(f'marts[{index}]', '지원하지 않는 기존 호환 템플릿 선택자')
    if len(set(marts)) != len(marts):
        _fail('marts', '중복 선택자')
    if any(mart in marts for mart in ('mart_funnel_reach', 'mart_funnel_ordered')):
        if 'funnel' not in mapping:
            _fail('funnel', '기존 퍼널 호환 템플릿에 필요한 단계 정의 누락')
    if 'funnel' in mapping:
        _fixed(mapping['funnel'], {'steps': ['view', 'cart', 'purchase']}, 'funnel')
    # 모든 지원 마트의 필수 이벤트·세션 열은 위의 고정 매핑으로 보장한다.
    return deepcopy(dict(mapping))


def load_contract(path: str | Path) -> SourceContract:
    """지정된 계약 파일 하나를 safe_load로 읽고 검증한다."""
    try:
        raw = Path(path).read_bytes()
        mapping = yaml.safe_load(raw.decode('utf-8'))
    except (OSError, UnicodeError, yaml.YAMLError):
        # 파일 내용이나 파서의 원문 조각을 오류 출력에 포함하지 않는다.
        raise ContractError('$: 계약 YAML을 읽을 수 없습니다') from None
    contract = SourceContract(validate_contract(mapping))
    contract.contract_sha256 = sha256(raw).hexdigest()
    return contract


def _quote_identifier(value: str, path: str) -> str:
    if type(value) is not str or _IDENTIFIER.fullmatch(value) is None:
        _fail(path, 'SQL 식별자 형식 위반')
    return f'"{value}"'


def common_event_select(contract: dict, schema: str, table: str) -> str:
    """부모가 제공한 유효 관계를 날짜 필터 없이 공통 이벤트 열로 선택한다."""
    checked = validate_contract(contract)
    relation = f'{_quote_identifier(schema, "schema")}.{_quote_identifier(table, "table")}'
    # 재해싱·세션 재구성·NULL 대체 없이 기존 열을 그대로 보존한다.
    aliases = [
        ('source_event_id', 'event_id'),
        ('event_date', 'event_date'),
        ('quality_flags', 'quality_flags'),
        ('data_origin', 'data_origin'),
    ]
    # 공통 필수 열은 검증된 YAML 매핑을 소비하고 SQL 식별자로 인용한다.
    field_targets = [
        ('event_time', 'event_ts_utc'), ('actor_id', 'actor_id'),
        ('action', 'action'), ('object_id', 'object_id'),
        ('session_key', 'session_key'),
    ]
    aliases.extend((checked['fields'][field]['from'], target)
                   for field, target in field_targets)
    columns = [f"'{checked['source_id']}'::text AS \"source_id\""]
    columns.extend(
        f'"raw".{_quote_identifier(source, "fields.from")} AS '
        f'{_quote_identifier(target, "common_model.column")}'
        for source, target in aliases
    )
    columns.extend(['NULL::numeric AS "amount"', 'NULL::numeric AS "quantity"',
                    # 전체 원문으로 category_id/price 및 제공 관계의 확장 열도 보존한다.
                    'to_jsonb("raw") AS "attributes"'])
    return 'SELECT\n    ' + ',\n    '.join(columns) + f'\nFROM {relation} AS "raw"'
