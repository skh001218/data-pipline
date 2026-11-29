"""elp 명령의 오프라인 진입점. 실제 연결과 비밀 해석은 수행하지 않는다."""
import argparse
import json
from pathlib import Path


def _load(data):
    import yaml

    class UniqueSafeLoader(yaml.SafeLoader):
        # 기본 YAML 파서는 중복 키를 마지막 값으로 덮어쓴다. 안전 옵션을 숨기지 않도록 거부한다.
        def construct_mapping(self, node, deep=False):
            self.flatten_mapping(node)
            mapping = {}
            for key, value in node.value:
                name = self.construct_object(key, deep=deep)
                if not isinstance(name, str) or name in mapping:
                    raise yaml.YAMLError('invalid or duplicate mapping key')
                mapping[name] = self.construct_object(value, deep=deep)
            return mapping

    return yaml.load(data, Loader=UniqueSafeLoader)


def _invalid(reason):
    return {'configuration_valid': False, 'execution_ready': False,
            'errors': [{'path': '$', 'reason': reason}], 'unresolved': [], 'confirmed': []}


def _assess_file(path):
    import yaml
    from .source_v2.validator import assess_safety

    try:
        # 파일 내용만 파싱한다. secret_ref는 검증기에서 이름으로만 검사한다.
        raw = path.read_bytes()
    except OSError:
        return None, None, _invalid('config_unreadable')
    try:
        config = _load(raw)
    except (yaml.YAMLError, UnicodeError, ValueError, RecursionError):
        return None, None, _invalid('invalid_yaml')
    try:
        return raw, config, assess_safety(config)
    except (TypeError, ValueError, RecursionError):
        return None, None, _invalid('invalid_config_value')


def _validate_file(path):
    report = _assess_file(path)[2]
    # Preserve the public validation payload; the parsed hash is internal to planning.
    report.pop('validated_config_sha256', None)
    return report


def _plan_file(path):
    from hashlib import sha256
    from .source_v2.mart_plan import preview_marts

    # Bind the preview to the same bytes the existing validator actually parsed.
    raw, config, validation = _assess_file(path)
    report = preview_marts(config, validation)
    report['config_sha256'] = sha256(raw).hexdigest() if raw is not None else None
    return (2 if report['errors'] else 3), report


def _inspect_file(path, test_provider):
    def refused(code, *, path='$', config_valid: bool | None = False):
        # 미실행은 실제 불합격이나 실행 승인으로 혼동하지 않는다.
        return {'inspection_status': 'not_run', 'configuration_valid': config_valid,
                'execution_ready': False, 'allowed_on_supplied_observations': False,
                'issues': [{'path': path, 'code': code}], 'tables': {},
                'relationship_drafts': []}

    # 일반 호출은 파일도 읽지 않는다. 환경, CLI 플래그, 설정으로 제공자를 선택할 수 없다.
    if test_provider is None:
        return 3, refused('approved_provider_unavailable', path='connection', config_valid=None)

    import yaml
    from .source_v2.inspect_offline import inspect_with_test_provider

    try:
        raw = path.read_bytes()
    except OSError:
        return 2, refused('config_unreadable')
    try:
        config = _load(raw)
    except (yaml.YAMLError, UnicodeError, ValueError, RecursionError):
        return 2, refused('invalid_yaml')
    try:
        result = inspect_with_test_provider(config, test_provider)
    except Exception:
        # 테스트 이음새에서도 제공자가 던진 원문을 진단에 내보내지 않는다.
        return 2, refused('inspect_test_provider_failed', config_valid=None)
    # 모의 정상 판정도 실제 inspect 성공 코드(0)를 반환하지 않는다.
    result['inspection_status'] = 'synthetic_only' if result['configuration_valid'] else 'not_run'
    return (2 if result['issues'] else 3), result


def main(argv=None, *, _inspect_test_provider=None):
    # 기존 ingest 및 단계별 스크립트의 진입점은 건드리지 않는다.
    parser = argparse.ArgumentParser(prog='elp')
    domains = parser.add_subparsers(dest='domain', required=True)
    source = domains.add_parser('source')
    commands = source.add_subparsers(dest='command', required=True)
    validate = commands.add_parser('validate')
    validate.add_argument('config', type=Path)
    inspect = commands.add_parser('inspect')
    inspect.add_argument('config', type=Path)
    mart = domains.add_parser('mart')
    plan = mart.add_subparsers(dest='command', required=True).add_parser('plan')
    plan.add_argument('config', type=Path)
    args = parser.parse_args(argv)
    if args.domain == 'mart':
        code, result = _plan_file(args.config)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return code
    if args.command == 'inspect':
        code, result = _inspect_file(args.config, _inspect_test_provider)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return code
    result = _validate_file(args.config)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    # 설정 오류와 유효하지만 실행할 수 없는 설정을 쉘에서도 구별한다.
    if result['errors']:
        return 2
    return 0 if result['execution_ready'] else 3
