"""Exercise the new elp command with only the approved YAML and affected cases."""
import json
import os
from pathlib import Path
import subprocess
import sys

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
