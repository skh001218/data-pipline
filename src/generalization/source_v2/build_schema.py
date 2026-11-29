import json
from pathlib import Path
from .operator_rules import REQUIRED

# 확정된 계약 조각만 담고 업무 기본값은 만들지 않는다.
def obj(properties, required=()):
    return {'type': 'object', 'properties': properties,
            'required': list(required), 'additionalProperties': False}

name = {'type': 'string', 'minLength': 1, 'pattern': r'\S'}
key = {'oneOf': [name, {'type': 'array', 'items': name, 'minItems': 1, 'uniqueItems': True}]}
string_map = {'type': 'object', 'additionalProperties': name}
table = obj({
    'role': {'enum': ['event_stream', 'entity_state', 'dimension']},
    'key': key, 'time': name, 'capture': {'enum': ['incremental', 'cdc']},
    'overlap_minutes': {'type': 'number'},
    'mapping': string_map, 'events_from': string_map, 'measures_from': string_map,
    'pii': {'type': 'object', 'additionalProperties': {'enum': ['hash', 'drop', 'keep']}},
    'history': {'enum': ['scd2', 'current']}
}, ['role', 'key', 'capture'])
table['allOf'] = [
    {'if': {'properties': {'role': {'const': 'event_stream'}}, 'required': ['role']},
     'then': {'required': ['time']}},
    {'if': {'properties': {'role': {'enum': ['entity_state', 'dimension']}}, 'required': ['role']},
     'then': {'properties': {'capture': {'const': 'cdc'}}}},
    {'if': {'properties': {'capture': {'const': 'incremental'}}, 'required': ['capture']},
     'then': {'required': ['overlap_minutes'], 'properties': {'role': {'const': 'event_stream'}}}}
]
schema = obj({
    'contract_version': {'type': 'integer', 'const': 2},
    'source_id': name,
    'connection': obj({
        'kind': {'const': 'postgres'},
        # 정본은 비밀 이름 문자열만 참조한다. 값을 읽거나 해석하지 않는다.
        'secret_ref': {'type': 'string', 'pattern': r'^[A-Za-z_][A-Za-z0-9_]*(?![\s\S])'},
        # 생략해도 읽기 전용 정책이다. 명시적인 쓰기 허용 선언은 거부한다.
        'read_only': {'const': True, 'default': True}, 'read_from': {'const': 'replica_or_cdc'}
    }, ['kind', 'secret_ref', 'read_from']),
    'tables': {'type': 'object', 'minProperties': 1, 'propertyNames': name, 'additionalProperties': table}
}, ['contract_version', 'source_id', 'connection', 'tables'])
# Extend only the six root shapes rejected by the literal section 18.5 example.
# Reference strings are syntax only: no catalog, external source or alias inference.
def names():
    return {'type': 'array', 'items': name}

def ref_list(pattern):
    return {'type': 'array', 'items': {'type': 'string', 'pattern': pattern}}

mart = obj({
    'name': name,
    'op': {'enum': list(REQUIRED)},
    'measure': name, 'top_n': {'type': 'integer'},
    # 미확정 payload는 후속 판정에서 경로별 보류로 반환한다.
    'numerator': {}, 'denominator': {}, 'function': {},
    'measures': names(),
    'grains': {'type': 'array', 'items': {'enum': ['day', 'week', 'month']}},
    # Section 18.6 declares a date-span string; validate its calendar dates separately.
    'period': {'type': 'string'},
    'filter': {'type': 'string'},
    'by': names(), 'as_of': {'enum': ['event_time', 'current']},
    'steps': names(),
    'within': {},
    'mode': {'enum': ['ordered', 'reach']},
    'start': obj({'action': name, 'first': {'type': 'boolean'}}, ['action']),
    'again': obj({'action': name}, ['action']),
    'within_days': {'type': 'array', 'items': {'type': 'integer'}},
    'cohort_grain': {'enum': ['day', 'week', 'month']}
}, ['name', 'op'])
# 실제 필수·배타 판정은 operator_rules가 담당한다. sequence 예제의 타입만 검사한다.
mart['allOf'] = [{
    'if': {'properties': {'op': {'const': 'sequence'}}, 'required': ['op']},
    'then': {'properties': {'within': obj({
        'actor': {'type': 'boolean'}, 'session': {}, 'days': {'type': 'integer'}
    })}}
}]
schema['properties'].update({
    'relationships': ref_list(r'^\s*[^\s.]+\.[^\s.]+\s*->\s*[^\s.]+\.[^\s.]+\s*$'),
    # In the unquoted canonical YAML, ': ' makes this a one-entry mapping.
    # Preserve that literal parsed shape instead of rewriting it into a string.
    'identity_links': {'type': 'array', 'items': {
        'type': 'object', 'minProperties': 1, 'maxProperties': 1,
        'propertyNames': {'type': 'string', 'pattern': r'^\s*[^\s.]+\.[^\s.]+\s*~\s*[^\s.]+\.[^\s.]+\s+\(normalize$'},
        'additionalProperties': {'type': 'string', 'pattern': r'^[^\s()]+\)$'}
    }},
    'definitions': obj({
        'revenue': obj({'expr': name, 'sign': {'const': 'net'}}, ['expr', 'sign']),
        'order_count': obj({'exclude': name}, ['exclude']),
        'timezone_for_calendar': name
    }),
    'marts': {'type': 'array', 'items': mart},
    'refresh': obj({'every_minutes': {'type': 'integer'}}, ['every_minutes']),
    'slack': obj({'llm_dimension_allowlist': names()}, ['llm_dimension_allowlist'])
})
schema.update({'$schema': 'https://json-schema.org/draft/2020-12/schema',
               'title': 'P1 오프라인 격리 계약 후보 (전체 v2 아님)',
               '$comment': '기획 ref 236973d859940bbbcfe68c6a7ba8fd52eb3c81dc. 기본값 없음. overlap 수치 범위 미확정.'})
Path(__file__).with_name('schema.json').write_text(json.dumps(schema, ensure_ascii=False, indent=2) + '\n')
