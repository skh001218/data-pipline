"""Exercise the new elp command with only the approved YAML and affected cases."""
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _example():
    # 기획서 YAML 블록을 편집 없이 실제 CLI로 전달한다.
    spec = (ROOT / 'docs/plan-detail/batch-pipeline.md').read_bytes()
    return spec.split('## 4. 소스 설정'.encode(), 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]


def _run(tmp_path, raw):
    config = tmp_path / 'source.yaml'
    config.write_bytes(raw)
    # 운영 환경 변수 없이 저장소 실행 파일과 잠긴 Python 의존성만 사용한다.
    cmd = [str(ROOT / 'scripts/elp'), 'source', 'validate', str(config)]
    process = subprocess.run(cmd, cwd=tmp_path, capture_output=True, text=True,
                             timeout=10, env={'PATH': str(Path(sys.executable).parent) + os.pathsep + os.defpath,
                                              'LANG': 'C.UTF-8', 'PYTHONDONTWRITEBYTECODE': '1'})
    assert process.stderr == ''
    return process.returncode, json.loads(process.stdout)


def test_canonical_is_valid_config_but_not_execution_ready(tmp_path):
    code, result = _run(tmp_path, _example())
    assert code == 3
    assert result['configuration_valid'] is True and result['execution_ready'] is False
    assert result['errors'] == []
    assert {item['path'] for item in result['unresolved']} >= {'marts[0].measures[0]', 'marts[0].by[0]', 'relationships[0]'}


def test_cross_operator_setting_is_invalid(tmp_path):
    example = _example().replace(b'    op: aggregate\n', b'    op: aggregate\n    steps: [view]\n', 1)
    code, result = _run(tmp_path, example)
    assert code == 2 and result['configuration_valid'] is False and result['execution_ready'] is False
    assert result['errors'] == [{'path': 'marts[0].steps', 'reason': 'exclusive'}]


def test_duplicate_read_only_is_invalid_without_echo(tmp_path):
    example = _example().replace(b'connection:\n', b'connection:\n  read_only: false\n  read_only: true\n', 1)
    code, result = _run(tmp_path, example)
    assert code == 2 and result['configuration_valid'] is False and result['execution_ready'] is False
    assert result['errors'] == [{'path': '$', 'reason': 'invalid_yaml'}]


CUSTOM_FIELDS = {
    'sql_sha256': 'a' * 64,
    'generated_by': 'codex 1.0',
    'approved_by': 'reviewer',
    'approved_at': '"2026-12-01T01:00:00Z"',
    'label': '검토됨',
}


def _custom_example(fields):
    text = _example().decode()
    before, tail = text.split('\nmarts:', 1)
    _, after = tail.split('\nrefresh:', 1)
    mart = '\nmarts:\n  - name: custom_mart\n    op: custom'
    mart += ''.join(f'\n    {key}: {value}' for key, value in fields.items())
    return (before + mart + '\nrefresh:' + after).encode()


def test_custom_metadata_keeps_approved_sql_unverified(tmp_path):
    code, result = _run(tmp_path, _custom_example(CUSTOM_FIELDS))
    assert code == 3 and result['configuration_valid'] is True
    assert result['execution_ready'] is False
    assert {'path': 'marts[0].sql_sha256',
            'reason': 'approved_sql_evidence_unconfirmed'} in result['unresolved']


@pytest.mark.parametrize('key', CUSTOM_FIELDS)
def test_custom_metadata_reports_missing_key(tmp_path, key):
    fields = {name: value for name, value in CUSTOM_FIELDS.items() if name != key}
    code, result = _run(tmp_path, _custom_example(fields))
    assert code == 2 and result['execution_ready'] is False
    assert [error['path'] for error in result['errors']] == [f'marts[0].{key}']


@pytest.mark.parametrize(('key', 'value'), [
    ('sql_sha256', 'bad_digest'),
    ('generated_by', '""'),
    ('approved_by', 'false'),
    ('approved_at', '"2026-02-30T01:00:00Z"'),
    ('approved_at', '"2026-12-01T01:00:00"'),
    ('label', 'arbitrary'),
    ('sql', 'SELECT 1'),
    ('by', '[customers.tier]'),
])
def test_custom_metadata_refuses_invalid_value_or_field(tmp_path, key, value):
    code, result = _run(tmp_path, _custom_example(CUSTOM_FIELDS | {key: value}))
    assert code == 2 and result['execution_ready'] is False
    assert {error['path'] for error in result['errors']} == {f'marts[0].{key}'}


def test_custom_metadata_is_exclusive_to_custom(tmp_path):
    raw = _example().replace(b'    op: aggregate\n', b'    op: aggregate\n    approved_by: reviewer\n', 1)
    code, result = _run(tmp_path, raw)
    assert code == 2 and result['execution_ready'] is False
    assert result['errors'] == [{'path': 'marts[0].approved_by', 'reason': 'exclusive'}]


def test_relationship_to_undeclared_table_reports_relationship_path(tmp_path):
    raw = _example().replace(b'-> orders.order_id', b'-> absent.order_id', 1)
    code, result = _run(tmp_path, raw)
    assert code == 2 and result['execution_ready'] is False
    assert result['errors'] == [{'path': 'relationships[0]', 'reason': 'relationship_table_undeclared'}]
