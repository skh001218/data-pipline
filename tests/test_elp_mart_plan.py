"""Exercise the offline mart CLI using the unchanged v19 contract and refusal cases."""
from hashlib import sha256
import json
import os
import subprocess
import sys

from test_elp_source_validate import ROOT, _example


def _plan(tmp_path, raw):
    config = tmp_path / 'source.yaml'
    config.write_bytes(raw)
    # Run the actual repository entry point with no inherited credentials or database settings.
    proc = subprocess.run([str(ROOT / 'scripts/elp'), 'mart', 'plan', str(config)], cwd=tmp_path,
                          capture_output=True, text=True, timeout=10,
                          env={'PATH': str(os.path.dirname(sys.executable)) + os.pathsep + os.defpath,
                               'LANG': 'C.UTF-8', 'PYTHONDONTWRITEBYTECODE': '1'})
    assert proc.stderr == ''
    return proc.returncode, json.loads(proc.stdout)


def test_v19_example_has_only_a_declarative_aggregate_plan(tmp_path):
    raw = _example()
    code, report = _plan(tmp_path, raw)
    assert code == 3
    assert report['configuration_valid'] is True and report['execution_ready'] is False
    assert report['config_sha256'] == sha256(raw).hexdigest()
    assert report['declared_tables'] == ['app_events', 'categories', 'customers', 'order_items', 'orders', 'products']
    aggregate, sequence, recurrence = report['marts']
    assert aggregate['name'] == 'monthly_kpi_by_tier'
    assert aggregate['grains'] == ['day', 'month']
    assert [item['name'] for item in aggregate['measures']] == ['actors', 'revenue', 'orders']
    assert [item['source_tables'] for item in aggregate['measures']] == [[], ['order_items'], []]
    assert aggregate['declared_dimension_tables'] == ['customers']
    assert aggregate['join_path'] is None and aggregate['generated_sql'] is None
    assert {item['reason'] for item in aggregate['unresolved']} >= {
        'join_evidence_unconfirmed', 'grain_evidence_unconfirmed', 'measure_binding_unconfirmed'}
    assert [(m['op'], m['status']) for m in (sequence, recurrence)] == [
        ('sequence', 'operator_not_planned'), ('recurrence', 'operator_not_planned')]
    assert 'SHOP_DEMO_RO_DSN' not in json.dumps(report)


def test_invalid_and_unconfirmed_definition_are_not_executable(tmp_path):
    invalid = _example().replace(b'    op: aggregate\n', b'    op: aggregate\n    steps: [view]\n', 1)
    code, report = _plan(tmp_path, invalid)
    assert code == 2 and report['marts'] == []
    assert report['errors'] == [{'path': 'marts[0].steps', 'reason': 'exclusive'}]
    # Similar-looking expression text must not be compiled or treated as the approved definition.
    unknown = _example().replace(b'order_items.quantity * order_items.unit_price', b'not_confirmed_expression')
    code, report = _plan(tmp_path, unknown)
    assert code == 3 and not report['execution_ready']
    assert report['marts'][0]['measures'][1]['source_tables'] == []
    assert report['marts'][0]['generated_sql'] is None
    assert 'not_confirmed_expression' not in json.dumps(report)


def test_unspecified_ratio_payload_is_held_by_existing_validator(tmp_path):
    # Even a plausible text operand has no approved wire semantics in the contract.
    raw = _example().replace(b'    op: aggregate\n    measures: [actors, revenue, orders]\n',
                             b'    op: ratio\n    numerator: revenue\n    denominator: orders\n', 1)
    code, report = _plan(tmp_path, raw)
    assert code == 2 and not report['execution_ready'] and report['marts'] == []
    assert {item['path'] for item in report['errors'] if item['reason'].startswith('unresolved:')} == {
        'marts[0].numerator', 'marts[0].denominator'}
