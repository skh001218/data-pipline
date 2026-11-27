"""elp 명령의 오프라인 진입점. 연결/비밀 해석/inspect는 수행하지 않는다."""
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


def main(argv=None):
    # 기존 ingest 및 단계별 스크립트의 진입점은 건드리지 않는다.
    parser = argparse.ArgumentParser(prog='elp')
    source = parser.add_subparsers(dest='domain', required=True).add_parser('source')
    validate = source.add_subparsers(dest='command', required=True).add_parser('validate')
    validate.add_argument('config', type=Path)
    args = parser.parse_args(argv)
    result = _validate_file(args.config)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    # 설정 오류와 유효하지만 실행할 수 없는 설정을 쉘에서도 구별한다.
    if result['errors']:
        return 2
    return 0 if result['execution_ready'] else 3
