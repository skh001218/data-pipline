"""오프라인 계약 조각 검증기. validate는 입력 변경과 외부 입출력을 하지 않는다."""
import json
import math
import re
from datetime import datetime
from pathlib import Path
from .definition_refs import missing_definition_references
from .operator_rules import check_marts

# 로컬 후보 스키마만 읽는다. 환경변수나 참조된 비밀값은 읽지 않는다.
SCHEMA = json.loads(Path(__file__).with_name('schema.json').read_text())


def _path(base, key):
    if isinstance(key, int):
        return f'{base}[{key}]'
    if isinstance(key, str) and re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', key):
        return f'{base}.{key}' if base else key
    return f'{base}[{json.dumps(key, ensure_ascii=True)}]'


def _valid_datetime(value):
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return False
    return parsed.utcoffset() is not None


def _check(value, schema, path):
    if schema is False:
        return [{'path': path or '$', 'reason': 'exclusive'}]
    errors = []
    def fail(reason, at=path):
        errors.append({'path': at or '$', 'reason': reason})
    kind = schema.get('type')
    matches = {'object': isinstance(value, dict), 'array': isinstance(value, list),
               'string': isinstance(value, str), 'boolean': type(value) is bool,
               'integer': type(value) is int,
               'number': type(value) in (int, float) and (type(value) is int or math.isfinite(value))}
    if kind and not matches[kind]:
        fail('type: ' + kind)
        return errors
    if 'const' in schema and (type(value) is not type(schema['const']) or value != schema['const']):
        fail('고정 선언과 다름')
    if 'enum' in schema and value not in schema['enum']:
        fail('허용된 선택지가 아님')
    if 'minimum' in schema and matches['number'] and value < schema['minimum']:
        fail('최솟값 미만')
    if 'oneOf' in schema:
        branches = [(option, _check(value, option, path)) for option in schema['oneOf']]
        if sum(not problems for _, problems in branches) != 1:
            structured = [problems for option, problems in branches
                          if option.get('type') in ('object', 'array') and matches[option['type']]]
            if len(structured) == 1 and structured[0]:
                errors.extend(structured[0])
            else:
                fail('허용된 형식 중 하나와 일치해야 함')
    if isinstance(value, str):
        if len(value) < schema.get('minLength', 0):
            fail('빈 이름 불가')
        if 'pattern' in schema and re.search(schema['pattern'], value) is None:
            fail('이름 형식 위반; 인라인 접속 문자열 불가')
        elif schema.get('format') == 'date-time' and not _valid_datetime(value):
            fail('시간대가 포함된 유효한 승인 시각 필요')
    if isinstance(value, dict):
        props = schema.get('properties', {})
        for key in schema.get('required', []):
            if key not in value:
                fail('필수 키 누락', _path(path, key))
        if len(value) < schema.get('minProperties', 0):
            fail('테이블을 하나 이상 선언해야 함')
        if len(value) > schema.get('maxProperties', float('inf')):
            fail('too many mapping entries')
        for key, item in value.items():
            child = _path(path, key)
            if 'propertyNames' in schema:
                errors.extend(_check(key, schema['propertyNames'], child))
            if key in props:
                errors.extend(_check(item, props[key], child))
            elif schema.get('additionalProperties') is False:
                fail('격리 계약 범위 밖 또는 알 수 없는 필드; 인라인 자격증명 허용 안 함', child)
            elif isinstance(schema.get('additionalProperties'), dict):
                errors.extend(_check(item, schema['additionalProperties'], child))
    if isinstance(value, list):
        if len(value) < schema.get('minItems', 0):
            fail('빈 키 목록 불가')
        if schema.get('uniqueItems') and any(v == other for i, v in enumerate(value) for other in value[:i]):
            fail('중복 키 이름 불가')
        if 'items' in schema:
            for i, item in enumerate(value):
                errors.extend(_check(item, schema['items'], _path(path, i)))
    for rule in schema.get('allOf', []):
        if not _check(value, rule['if'], path):
            errors.extend(_check(value, rule['then'], path))
    return errors


def validate(config):
    # 반환값은 키 경로와 이유뿐이며 입력값을 출력하지 않는다.
    errors = _check(config, SCHEMA, '')
    # Semantic checks only follow structurally valid inputs, preserving keyed errors.
    if errors:
        return errors
    # 확정 위반과 아직 해석할 수 없는 payload를 경로와 함께 반환해 실행을 막는다.
    operator = check_marts(config.get('marts', []), source_id=config.get('source_id'))
    errors.extend({'path': issue['path'], 'reason': issue['code']} for issue in operator['errors'])
    # 같은 경로의 확정 오류가 있으면 모호한 문법 안내를 중복 반환하지 않는다.
    failed_paths = {issue['path'] for issue in operator['errors']}
    errors.extend({'path': item['path'], 'reason': 'unresolved: ' + item['reason']}
                  for item in operator['unspecified'] if item['path'] not in failed_paths)
    errors.extend(missing_definition_references(config))
    tables = config.get('tables', {})
    if config['connection']['kind'] == 'postgres':
        for i, relationship in enumerate(config.get('relationships', [])):
            if any(endpoint.strip().partition('.')[0] not in tables
                   for endpoint in relationship.split('->')):
                errors.append({'path': f'relationships[{i}]', 'reason': 'relationship_table_undeclared'})
    kept = {f'{table}.{column}'
            for table, spec in tables.items()
            for column, policy in spec.get('pii', {}).items() if policy == 'keep'}
    for i, mart in enumerate(config.get('marts', [])):
        for j, dimension in enumerate(mart.get('by', [])):
            if dimension in kept:
                errors.append({'path': f'marts[{i}].by[{j}]',
                               'reason': 'pii keep column forbidden as dimension'})
    for i, dimension in enumerate(config.get('slack', {}).get('llm_dimension_allowlist', [])):
        if dimension in kept:
            errors.append({'path': f'slack.llm_dimension_allowlist[{i}]',
                           'reason': 'pii keep column forbidden in LLM allowlist'})
    return errors


def assess_safety(config, evidence=None):
    """기존 설정 검사 뒤 내부 계획 증거만으로 집계·조인 안전을 분리 판정한다.

    evidence는 신뢰된 내부 호출자가 동일 설정/경로의 사실을 전달하는 인자다.
    해시는 설정 불일치 차단용이며, 관측 사실의 진위나 실행 권한을 증명하지 않는다.
    이 오프라인 후보에는 전체 실행 입장 검사가 없으므로 execution_ready는 항상 False다.
    """
    from .grain_decision import decide_grain
    from .fanout import decide_fanout
    import hashlib

    errors = validate(config)
    report = {'configuration_valid': not errors, 'execution_ready': False,
              'errors': errors, 'unresolved': [], 'confirmed': []}
    if errors:
        return report
    if config['connection']['kind'] == 'file':
        report['unresolved'].append({'path': 'files', 'reason': 'file_reader_evidence_unconfirmed'})
    # 설정 파일에서 증거를 받지 않고 현재 설정과 같은 내부 증거만 사용한다.
    if not isinstance(evidence, dict):
        evidence = {}
    if evidence:
        try:
            raw = json.dumps(config, ensure_ascii=False, sort_keys=True,
                             separators=(',', ':'), allow_nan=False).encode()
            digest = hashlib.sha256(raw).hexdigest()
        except (TypeError, ValueError, RecursionError):
            digest = None
        if digest is None or evidence.get('config_sha256') != digest:
            evidence = {}
    grain_proofs = evidence.get('grain')
    join_proofs = evidence.get('joins')
    grain_proofs = grain_proofs if isinstance(grain_proofs, dict) else {}
    join_proofs = join_proofs if isinstance(join_proofs, dict) else {}
    relationships = config.get('relationships', [])
    verified_relationships = set()

    for i, mart in enumerate(config.get('marts', [])):
        path = f'marts[{i}]'
        if mart['op'] == 'custom':
            report['unresolved'].append({'path': f'{path}.sql_sha256',
                                         'reason': 'approved_sql_evidence_unconfirmed'})
        measure_paths = [f'{path}.measures[{j}]' for j, _ in enumerate(mart.get('measures', []))]
        measure_paths += [f'{path}.{k}' for k in ('measure', 'numerator', 'denominator') if k in mart]
        grains = mart.get('grains', [])
        for key in measure_paths:
            observations = grain_proofs.get(key)
            by_target = {}
            if (grains and isinstance(observations, (list, tuple)) and all(
                isinstance(o, dict) and isinstance(o.get('target_grain'), str)
                and o['target_grain'] in grains and o.keys() <= {
                    'kind', 'fine_grain', 'target_grain', 'source', 'aligned', 'coarsening'
                } for o in observations
            )):
                by_target = {o['target_grain']: o for o in observations}
                # 중복된 대상별 관측을 마지막 값으로 덮어쓰지 않는다.
                if len(by_target) != len(observations):
                    by_target = {}
            decisions = [decide_grain(**o) for o in by_target.values()]
            refusals = dict.fromkeys(d.reason for d in decisions if d.status == 'refused')
            for reason in refusals:
                errors.append({'path': key, 'reason': reason})
            if not refusals:
                if (not grains or set(grains) != by_target.keys()
                        or any(d.status != 'allowed' for d in decisions)):
                    report['unresolved'].append({'path': key, 'reason': 'grain_evidence_unconfirmed'})
                else:
                    report['confirmed'].append(key)

        for j, dimension in enumerate(mart.get('by', [])):
            key = f'{path}.by[{j}]'
            proof = join_proofs.get(key)
            # 차원 열의 테이블에 경로 종점을 고정한다. 문자열이나 화살표에서 키를 추론하지 않는다.
            target, sep, column = dimension.partition('.')
            if (sep and target and column and isinstance(proof, dict)
                    and proof.get('target_table') == target
                    and isinstance(proof.get('path'), (tuple, list))
                    and proof.keys() <= {'path', 'measure_table', 'target_table',
                                         'measure_side_proven', 'path_resolved_unique'}):
                result = decide_fanout(relationships, **proof)
                if result.status == 'reject':
                    errors.extend({'path': key, 'reason': reason} for reason in result.reasons)
                    continue
                if result.status == 'safe':
                    # 구조적 판단은 이 단일 근거 경로에만 해당한다. 모든 측정값의 조인 승인 아님.
                    verified_relationships.update(step.relationship_index for step in proof['path'])
                    report['confirmed'].append(key)
                    continue
            report['unresolved'].append({'path': key, 'reason': 'join_evidence_unconfirmed'})
    for i, _ in enumerate(relationships):
        if i not in verified_relationships:
            report['unresolved'].append({'path': f'relationships[{i}]', 'reason': 'relationship_evidence_unconfirmed'})
    return report
