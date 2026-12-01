"""Check the file-list validation and inspect boundaries using only configuration."""

import json
from pathlib import Path
import subprocess
import sys

import pytest

from generalization.cli import main
from generalization.source_v2.validator import validate


ROOT = Path(__file__).resolve().parents[1]


def _config(files=('sample.csv',)):
    return {
        'contract_version': 2,
        'source_id': 'demo_file',
        'connection': {'kind': 'file'},
        'files': list(files),
    }


def test_file_list_uses_existing_cli_without_opening_inputs(tmp_path):
    config = _config(files=('not-present.csv', 'subdir/not-present.xlsx'))
    config_path = tmp_path / 'source.yaml'
    config_path.write_text(json.dumps(config), encoding='utf-8')
    result = subprocess.run(
        [sys.executable, str(ROOT / 'scripts/elp'), 'source', 'validate', str(config_path)],
        cwd=tmp_path, capture_output=True, text=True, timeout=10, check=False,
    )
    assert result.stderr == ''
    assert result.returncode == 3
    assert json.loads(result.stdout) == {
        'configuration_valid': True, 'execution_ready': False, 'errors': [],
        'unresolved': [{'path': 'files', 'reason': 'file_reader_evidence_unconfirmed'}],
        'confirmed': [],
    }


@pytest.mark.parametrize(('files', 'path'), [
    ([], 'files'),
    ('sample.csv', 'files'),
    ({'path': 'sample.csv'}, 'files'),
    ([{'path': 'sample.csv'}], 'files[0]'),
    (['   '], 'files[0]'),
    (['sample.csv', 'sample.csv'], 'files'),
])
def test_malformed_file_list(files, path):
    assert path in {error['path'] for error in validate(dict(_config(), files=files))}


def test_file_list_is_required():
    config = _config()
    del config['files']
    assert validate(config) == [{'path': 'files', 'reason': '필수 키 누락'}]


def test_file_rejects_tables_and_postgres_connection_fields():
    config = _config()
    config['tables'] = {'items': {'role': 'dimension', 'key': 'id', 'capture': 'cdc'}}
    config['connection'].update(secret_ref='DEMO_RO_DSN', read_from='replica_or_cdc', read_only=True)
    assert {error['path'] for error in validate(config)} == {
        'tables', 'connection.secret_ref', 'connection.read_from', 'connection.read_only',
    }


def test_postgres_requires_tables_and_rejects_files():
    config = _config()
    config['connection'] = {'kind': 'postgres', 'secret_ref': 'DEMO_RO_DSN',
                            'read_from': 'replica_or_cdc'}
    assert {error['path'] for error in validate(config)} == {'files', 'tables'}
    del config['files']
    config['tables'] = {'items': {'role': 'dimension', 'key': 'id', 'capture': 'cdc'}}
    assert validate(config) == []
    del config['connection']['secret_ref']
    del config['connection']['read_from']
    assert {error['path'] for error in validate(config)} == {
        'connection.secret_ref', 'connection.read_from',
    }


def test_file_still_requires_explicit_business_definitions():
    config = _config()
    config['marts'] = [{'name': 'daily', 'op': 'aggregate', 'measures': ['revenue'],
                        'grains': ['day']}]
    assert validate(config) == [
        {'path': 'marts[0].measures[0]', 'reason': 'required business definition missing'},
    ]


def test_file_rejects_relationships_without_declared_tables():
    config = _config()
    config['relationships'] = ['input.item_id -> items.id']
    assert validate(config) == [{'path': 'relationships[0]', 'reason': 'exclusive'}]
    config['relationships'] = []
    assert validate(config) == []


def test_file_inspect_never_invokes_synthetic_provider(tmp_path, capsys):
    path = tmp_path / 'source.yaml'
    path.write_text(json.dumps(_config()), encoding='utf-8')

    def forbidden(_):
        pytest.fail('file configuration invoked the provider')

    assert main(['source', 'inspect', str(path)], _inspect_test_provider=forbidden) == 2
    report = json.loads(capsys.readouterr().out)
    assert report['configuration_valid'] is True
    assert report['execution_ready'] is False
    assert report['inspection_status'] == 'not_run'
    assert report['allowed_on_supplied_observations'] is False
    assert report['issues'] == [{'path': 'connection.kind', 'code': 'inspect_requires_postgres'}]
    assert report['tables'] == {} and report['relationship_drafts'] == []
