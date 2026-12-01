"""Key-path regression cases for the source validation entry point."""

import json

import pytest

from generalization.cli import main
from generalization.source_v2.inspect_postgres import inspect_catalog
from generalization.source_v2.validator import validate


@pytest.mark.parametrize(('op', 'options', 'expected'), [
    ('aggregate', {'measures': [], 'grains': ['day']}, 'measures'),
    ('aggregate', {'measures': ['actors'], 'grains': []}, 'grains'),
    ('sequence', {'steps': [], 'mode': 'ordered', 'within': {'actor': True, 'days': 7}}, 'steps'),
    ('sequence', {'steps': ['view'], 'mode': 'ordered', 'within': {'actor': False, 'days': 7}},
     'within.actor'),
    ('sequence', {'steps': ['view'], 'mode': 'ordered', 'within': {'actor': True, 'days': 0}},
     'within.days'),
    ('sequence', {'steps': ['view'], 'mode': 'reach', 'within': {'actor': True, 'days': '7'}},
     'within.days'),
    ('recurrence', {'start': {'action': 'view'}, 'again': {'action': 'paid'}, 'within_days': []},
     'within_days'),
    ('recurrence', {'start': {'action': 'view'}, 'again': {'action': 'paid'}, 'within_days': [-1]},
     'within_days[0]'),
])
def test_invalid_operator_setting_reports_its_key(tmp_path, capsys, op, options, expected):
    config = {'contract_version': 2, 'source_id': 'local_file',
              'connection': {'kind': 'file'}, 'files': ['preserved.csv'],
              'marts': [{'name': 'valid', 'op': 'aggregate', 'measures': ['actors'], 'grains': ['day']},
                        {'name': 'candidate', 'op': op, **options}]}
    path = tmp_path / 'source.yaml'
    path.write_text(json.dumps(config))
    assert main(['source', 'validate', str(path)]) == 2
    result = json.loads(capsys.readouterr().out)
    assert result['configuration_valid'] is result['execution_ready'] is False
    assert [error['path'] for error in result['errors']] == [f'marts[1].{expected}']


def test_ambiguous_relationship_is_refused_before_catalog_access():
    config = {'contract_version': 2, 'source_id': 'fixture',
              'connection': {'kind': 'postgres', 'secret_ref': 'TEST_REF', 'read_from': 'replica_or_cdc'},
              'tables': {'src': {'key': 'id', 'role': 'dimension', 'capture': 'cdc'}},
              'relationships': ['src.id->hidden -> src.id']}
    errors = validate(config)
    assert [error['path'] for error in errors] == ['relationships[0]']
    assert inspect_catalog(config, None, schema='fixture')['issues'] == errors
