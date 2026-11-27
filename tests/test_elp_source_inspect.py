"""Verify public inspect refuses and test-only metadata stays synthetic."""
import json
import os
from pathlib import Path
import subprocess
import sys

from generalization.cli import main
from generalization.source_v2.inspect_offline import MetadataSnapshot

ROOT = Path(__file__).resolve().parents[1]


def test_public_inspect_without_authority_refuses_without_reading_config(tmp_path):
    # 존재하지 않는 경로여도 승인 경계에서 먼저 중단해야 한다.
    cmd = [str(ROOT / 'scripts/elp'), 'source', 'inspect', str(tmp_path / 'missing.yml')]
    run = subprocess.run(cmd, cwd=tmp_path, text=True, capture_output=True, timeout=5,
                         env={'PATH': str(Path(sys.executable).parent) + os.pathsep + os.defpath,
                              'LANG': 'C.UTF-8', 'PYTHONDONTWRITEBYTECODE': '1'})
    assert run.returncode == 3 and not run.stderr
    result = json.loads(run.stdout)
    assert result['inspection_status'] == 'not_run' and result['configuration_valid'] is None
    assert result['execution_ready'] is False
    assert result['issues'] == [{'path': 'connection', 'code': 'approved_provider_unavailable'}]


def test_only_test_provider_is_called_once_and_never_reports_live_success(tmp_path, capsys):
    cfg = tmp_path / 'source.yaml'
    cfg.write_text('contract_version: 2\nsource_id: fixture\nconnection: {kind: postgres, secret_ref: TEST_ONLY_REF, read_from: replica_or_cdc}\ntables: {orders: {role: entity_state, key: id, capture: cdc}}\n', encoding='utf-8')
    calls = []

    def provider(request):
        # 제공자에는 조사 요구사항만 전달되고 연결 설정은 전달되지 않는다.
        calls.append(request)
        return MetadataSnapshot({'orders': {'exists': True, 'duplicate_keys': False,
            'columns': {'id': {'exists': True, 'role_type_compatible': True,
                               'type_name': 'bigint'}}}}, False)

    assert main(['source', 'inspect', str(cfg)], _inspect_test_provider=provider) == 3
    captured = capsys.readouterr()
    result = json.loads(captured.out)
    assert not captured.err and len(calls) == 1 and set(calls[0]) == {'orders'}
    assert result['inspection_status'] == 'synthetic_only' and result['scope'] == 'synthetic_metadata_only'
    assert result['allowed_on_supplied_observations'] is True and result['execution_ready'] is False
    assert result['tables']['orders']['columns']['id']['type_name'] == 'bigint'
    assert 'TEST_ONLY_REF' not in captured.out
