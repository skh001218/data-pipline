import json
from pathlib import Path
from .operator_rules import CUSTOM_PROVENANCE, REQUIRED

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
postgres_options = {
    # 정본은 비밀 이름만 참조한다. 값을 읽거나 해석하지 않는다.
    'secret_ref': {'type': 'string', 'pattern': r'^[A-Za-z_][A-Za-z0-9_]*(?![\s\S])'},
    # 생략해도 읽기 전용 정책이다. 명시적인 쓰기 허용 선언은 거부한다.
    'read_only': {'const': True, 'default': True},
    'read_from': {'const': 'replica_or_cdc'}
}
schema = obj({
    'contract_version': {'type': 'integer', 'const': 2},
    'source_id': name,
    'connection': obj({
        'kind': {'enum': ['postgres', 'file']},
        **postgres_options
    }, ['kind']),
    'tables': {'type': 'object', 'minProperties': 1, 'propertyNames': name, 'additionalProperties': table},
    'files': {'type': 'array', 'items': name, 'minItems': 1, 'uniqueItems': True}
}, ['contract_version', 'source_id', 'connection'])
schema['allOf'] = [
    {'if': {'properties': {'connection': {'type': 'object', 'properties': {'kind': {'const': 'postgres'}},
                                          'required': ['kind']}}, 'required': ['connection']},
     'then': {'required': ['tables'],
              'properties': {'files': False,
                             'connection': {'required': ['secret_ref', 'read_from']}}}},
    {'if': {'properties': {'connection': {'type': 'object', 'properties': {'kind': {'const': 'file'}},
                                          'required': ['kind']}}, 'required': ['connection']},
     'then': {'required': ['files'],
              'properties': {'tables': False, 'relationships': {'items': False},
                             'connection': {'properties': dict.fromkeys(postgres_options, False)}}}}
]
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
    'measures': {**names(), 'minItems': 1},
    'grains': {'type': 'array', 'minItems': 1, 'items': {'enum': ['day', 'week', 'month']}},
    'by': names(), 'as_of': {'enum': ['event_time', 'current']},
    'steps': {**names(), 'minItems': 1},
    'within': {},
    'mode': {'enum': ['ordered', 'reach']},
    'start': obj({'action': name, 'first': {'type': 'boolean'}}, ['action']),
    'again': obj({'action': name}, ['action']),
    'within_days': {'type': 'array', 'minItems': 1, 'items': {'type': 'integer', 'minimum': 1}},
    'cohort_grain': {'enum': ['day', 'week', 'month']},
    'sql_sha256': {'type': 'string', 'pattern': r'^[0-9a-f]{64}(?![\s\S])'},
    'generated_by': name,
    'approved_by': name,
    'approved_at': {'type': 'string', 'format': 'date-time',
                    'pattern': (r'^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}'
                                r'(\.[0-9]+)?(Z|[+-](0[0-9]|1[0-9]|2[0-3]):[0-5][0-9])(?![\s\S])')},
    'label': {'enum': ['LLM 생성 · 검토 전', '검토됨']}
}, ['name', 'op'])
# operator_rules는 범용 연산을 검사한다. 여기서는 sequence 타입과 custom 출처를 검사한다.
actor_scope = obj({
    'actor': {'const': True}, 'session': {}, 'days': {'type': 'integer', 'minimum': 1}
})
mart['allOf'] = [{
    'if': {'properties': {'op': {'const': 'sequence'}, 'mode': {'const': 'ordered'}},
           'required': ['op', 'mode']},
    'then': {'properties': {'within': actor_scope}}
}, {
    'if': {'properties': {'op': {'const': 'sequence'}, 'mode': {'const': 'reach'}},
           'required': ['op', 'mode']},
    'then': {'properties': {
        'within': {'oneOf': [{'const': 'session'}, actor_scope]},
        'steps': {**names(), 'minItems': 1, 'uniqueItems': True},
    }}
}, {
    'if': {'properties': {'op': {'const': 'custom'}}, 'required': ['op']},
    'then': {'required': list(CUSTOM_PROVENANCE),
             'properties': {field: False for field in mart['properties']
                            if field not in {'name', 'op', *CUSTOM_PROVENANCE}}}
}, {
    'if': {'properties': {'op': {'enum': [op for op in REQUIRED if op != 'custom']}},
           'required': ['op']},
    'then': {'properties': dict.fromkeys(CUSTOM_PROVENANCE, False)}
}]
# The arrow is a delimiter, never part of an endpoint token.
relation_name = r'(?:(?!->)[^\s.])+'
endpoint = rf'{relation_name}\.{relation_name}'
schema['properties'].update({
    'relationships': ref_list(rf'^\s*{endpoint}\s*->\s*{endpoint}\s*$'),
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
               '$comment': '기획 e02bd7ea403634cab268b75b0c1080d5ec47545e 배치 §4·§13 B1. overlap 수치 범위 미확정.'})
Path(__file__).with_name('schema.json').write_text(json.dumps(schema, ensure_ascii=False, indent=2) + '\n')
