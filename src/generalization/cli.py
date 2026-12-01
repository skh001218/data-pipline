"""elp 소스 검증과 승인된 B1 연결 점검 진입점."""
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


def _validate_file(path):
    import yaml
    from .source_v2.validator import assess_safety

    try:
        # 파일 내용만 파싱한다. secret_ref는 검증기에서 이름으로만 검사한다.
        raw = path.read_bytes()
    except OSError:
        return _invalid('config_unreadable')
    try:
        config = _load(raw)
    except (yaml.YAMLError, UnicodeError, ValueError, RecursionError):
        return _invalid('invalid_yaml')
    try:
        return assess_safety(config)
    except (TypeError, ValueError, RecursionError):
        return _invalid('invalid_config_value')


def _inspect_file(path, test_provider):
    def refused(code, *, path='$', config_valid: bool | None = False):
        # 미실행은 실제 불합격이나 실행 승인으로 혼동하지 않는다.
        return {'inspection_status': 'not_run', 'configuration_valid': config_valid,
                'execution_ready': False, 'allowed_on_supplied_observations': False,
                'issues': [{'path': path, 'code': code}], 'tables': {},
                'relationship_drafts': []}

    approval = None
    if test_provider is None:
        from .source_v2.approved_b1_inspect import ApprovalError, read_approval

        try:
            approval = read_approval()
        except ApprovalError:
            return 3, refused('approved_provider_scope_unconfirmed', path='connection', config_valid=None)
        if approval is None:
            return 3, refused('approved_provider_unavailable', path='connection', config_valid=None)

    import yaml

    try:
        raw = path.read_bytes()
    except OSError:
        return 2, refused('config_unreadable')
    try:
        config = _load(raw)
    except (yaml.YAMLError, UnicodeError, ValueError, RecursionError):
        return 2, refused('invalid_yaml')
    if approval is not None:
        from .source_v2.approved_b1_inspect import SessionError, inspect_approved
        from .source_v2.validator import validate

        try:
            if validate(config):
                return 2, refused('invalid_config_value')
        except (TypeError, ValueError, RecursionError):
            return 2, refused('invalid_config_value')
        try:
            result = inspect_approved(config, raw, approval)
        except ApprovalError:
            return 3, refused('approved_provider_scope_unconfirmed', path='connection', config_valid=True)
        except (SessionError, ImportError):
            return 2, refused('approved_session_unconfirmed', path='connection', config_valid=True)
        result['inspection_status'] = 'completed'
        return (0 if result['allowed_on_catalog_and_sample_observations'] else 2), result

    from .source_v2.inspect_offline import inspect_with_test_provider

    try:
        result = inspect_with_test_provider(config, test_provider)
    except Exception:
        # 테스트 이음새에서도 제공자가 던진 원문을 진단에 내보내지 않는다.
        return 2, refused('inspect_test_provider_failed', config_valid=None)
    # 모의 정상 판정도 실제 inspect 성공 코드(0)를 반환하지 않는다.
    postgres = result['configuration_valid'] and config['connection']['kind'] == 'postgres'
    result['inspection_status'] = 'synthetic_only' if postgres else 'not_run'
    return (2 if result['issues'] else 3), result


def main(argv=None, *, _inspect_test_provider=None):
    # 기존 ingest 및 단계별 스크립트의 진입점은 건드리지 않는다.
    parser = argparse.ArgumentParser(prog='elp')
    source = parser.add_subparsers(dest='domain', required=True).add_parser('source')
    commands = source.add_subparsers(dest='command', required=True)
    validate = commands.add_parser('validate')
    validate.add_argument('config', type=Path)
    inspect = commands.add_parser('inspect')
    inspect.add_argument('config', type=Path)
    args = parser.parse_args(argv)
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
