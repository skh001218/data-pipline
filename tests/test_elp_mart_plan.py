"""Exercise the offline mart CLI using the unchanged v19 contract and refusal cases."""
from copy import deepcopy
from datetime import date
from hashlib import sha256
import json
import os
import sqlite3
from sqlite3 import dbapi2
import subprocess
import sys

import yaml

from generalization.cli import _load, main
from generalization.source_v2 import recurrence as recurrence_model
from generalization.source_v2.recurrence import generate_repurchase
from generalization.source_v2.actor_sequence import generate_actor_sequence
from generalization.source_v2.mart_plan import preview_marts
from generalization.source_v2.validator import assess_safety
from test_elp_source_validate import ROOT, _example


def _plan(tmp_path, raw):
    config = tmp_path / 'source.yaml'
    config.write_bytes(raw)
    # Run the actual repository entry point with no inherited credentials or database settings.
    proc = subprocess.run([str(ROOT / 'scripts/elp'), 'mart', 'plan', str(config)], cwd=tmp_path,
                          capture_output=True, text=True, timeout=10,
                          env={'PATH': str(os.path.dirname(sys.executable)) + os.pathsep + os.defpath,
                               # 현재 로드된 기존 설치 경로만 하위 CLI에 전달한다.
                               'PYTHONPATH': os.path.dirname(os.path.dirname(yaml.__file__)),
                               'HOME': os.environ.get('HOME', str(tmp_path)),
                               'TMPDIR': os.environ.get('TMPDIR', str(tmp_path)),
                               'LANG': 'C.UTF-8', 'PYTHONDONTWRITEBYTECODE': '1'})
    assert proc.stderr == ''
    return proc.returncode, json.loads(proc.stdout)


def test_v19_example_has_declarative_aggregate_and_synthetic_sequence_preview(tmp_path):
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
    # 실제 후보 실행기의 공개 구조와 포함 경계 metadata를 확인한다.
    model = generate_actor_sequence(_load(raw), 'view_to_paid_funnel')
    assert sequence == {
        'name': model.name, 'op': 'sequence', 'status': 'synthetic_sequence_preview',
        'execution_ready': False, 'join_path': None, 'generated_sql': model.sql,
        'stage_reach_sql': model.stage_reach_sql,
        'reach_check_name': 'ordered_stage_reach_nonincreasing', 'reach_check_sql': model.reach_check_sql,
        'actor_grain_check_name': 'ordered_actor_grain_unique',
        'actor_grain_check_sql': model.actor_grain_check_sql,
        'clock_scope': 'synthetic_utc_elapsed_from_first_view', 'exact_window_boundary': 'inclusive',
    }
    assert "<= s.event_ts_utc + interval '168 hours'" in sequence['generated_sql']
    assert 'boundary_unconfirmed' not in sequence['generated_sql']
    executable = generate_repurchase(_load(raw), 'repurchase_30d', complete_through=date(2026, 2, 1))
    # The rendered SQL is byte-for-byte identical, but there is no executable binding.
    assert recurrence == {
        'name': 'repurchase_30d', 'op': 'recurrence', 'status': 'synthetic_repurchase_preview',
        'execution_ready': False, 'join_path': None, 'generated_sql': executable.sql,
        'dialect': 'sqlite', 'within_days': [30], 'cohort_grain': 'month', 'complete_through': None,
        'observation_end_status': 'unconfirmed', 'checks_status': 'not_run',
        'checks_required': [
            'recurrence_customer_unique', 'recurrence_insufficient_observation_excluded',
            'recurrence_monthly_repeat_count_lte_eligible_count',
        ],
    }
    print(f'canonical exit={code}; status={recurrence["status"]}; within_days={recurrence["within_days"]}; '
          f'cohort_grain={recurrence["cohort_grain"]}; complete_through={recurrence["complete_through"]}; '
          f'observation_end_status={recurrence["observation_end_status"]}; '
          f'checks_status={recurrence["checks_status"]}; checks_required={recurrence["checks_required"]}')
    assert 'SHOP_DEMO_RO_DSN' not in json.dumps(report)


def test_preview_requires_validation_bound_to_the_full_config():
    config = _load(_example())
    validation = assess_safety(config)
    unchanged = deepcopy(config)
    assert unchanged is not config
    model = generate_actor_sequence(config, 'view_to_paid_funnel')
    expected = {'generated_sql': model.sql, 'stage_reach_sql': model.stage_reach_sql,
                'reach_check_sql': model.reach_check_sql, 'actor_grain_check_sql': model.actor_grain_check_sql}
    sequence = preview_marts(unchanged, validation)['marts'][1]
    assert {key: sequence[key] for key in expected} == expected

    # Changing the source or another mart's expression still leaves the sequence renderable.
    other_source = deepcopy(config)
    other_source['source_id'] = 'other_demo'
    changed_definition = deepcopy(config)
    changed_definition['definitions']['revenue']['expr'] = 'order_items.unit_price'
    changed_sequence = deepcopy(config)
    changed_sequence['marts'][1]['within']['days'] = 8
    for changed in (other_source, changed_definition):
        assert generate_actor_sequence(changed, 'view_to_paid_funnel').sql == expected['generated_sql']
    assert assess_safety(changed_sequence)['configuration_valid'] is True

    # A legacy diagnostic mapping has no evidence that this exact config was validated.
    unbound = {key: validation[key] for key in (
        'configuration_valid', 'execution_ready', 'errors', 'unresolved', 'confirmed')}
    changed_repurchase = deepcopy(config)
    changed_repurchase['marts'][2]['within_days'] = [7]
    assert assess_safety(changed_repurchase)['configuration_valid'] is True
    for supplied, report in ((other_source, validation), (changed_definition, validation),
                             (changed_repurchase, validation),
                             (changed_sequence, validation), (unchanged, unbound)):
        rejected = preview_marts(supplied, report)
        assert rejected['execution_ready'] is False
        assert rejected['marts'] == []
        assert expected.keys().isdisjoint(rejected)
        assert {'checks_required', 'checks_status'}.isdisjoint(rejected)
        assert rejected['errors'] == [{'path': '$', 'reason': 'validation_config_unbound'}]


def test_unsupported_sequence_remains_unplanned_without_sql(tmp_path):
    # A valid declaration outside the generator's seven-day subset stays unplanned.
    raw = _example().replace(b'within: { actor: true, days: 7 }',
                             b'within: { actor: true, days: 8 }', 1)
    assert raw != _example()
    code, report = _plan(tmp_path, raw)
    assert code == 3 and report['configuration_valid'] is True
    assert report['execution_ready'] is False
    assert report['marts'][1] == {
        'name': 'view_to_paid_funnel', 'op': 'sequence', 'status': 'operator_not_planned',
        'execution_ready': False, 'join_path': None, 'generated_sql': None,
    }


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


def test_valid_but_unsupported_repurchase_remains_unplanned(tmp_path):
    # Multiple periods are valid declarations but not supported by this generator.
    raw = _example().replace(b'within_days: [30]', b'within_days: [7, 30]', 1)
    assert raw != _example()
    code, report = _plan(tmp_path, raw)
    assert code == 3 and report['configuration_valid'] is True and report['execution_ready'] is False
    assert report['marts'][2] == {
        'name': 'repurchase_30d', 'op': 'recurrence', 'status': 'operator_not_planned',
        'execution_ready': False, 'join_path': None, 'generated_sql': None,
    }
    print(f'unsupported exit={code}; recurrence={report["marts"][2]!r}')


def test_mart_plan_renders_configured_repurchase_without_sqlite_connection(tmp_path, monkeypatch, capsys):
    # Run the same CLI handler with SQLite connection creation forbidden.
    def forbid_connect(*args, **kwargs):
        raise AssertionError('offline plan attempted a SQLite connection')

    monkeypatch.setattr(sqlite3, 'connect', forbid_connect)
    monkeypatch.setattr(dbapi2, 'connect', forbid_connect)
    # Fail if planning calls the real runtime summarizer or either execution entry point.
    def forbid_checks(*args, **kwargs):
        raise AssertionError('offline plan attempted runtime recurrence checks')

    for name in ('summarize_monthly_repurchase', 'run_local_monthly_repurchase',
                 'run_local_monthly_repurchase_with_coverage'):
        monkeypatch.setattr(recurrence_model, name, forbid_checks)
    config = tmp_path / 'seven.yaml'
    config.write_bytes(_example().replace(b'within_days: [30]', b'within_days: [7]', 1))
    assert main(['mart', 'plan', str(config)]) == 3
    report = json.loads(capsys.readouterr().out)
    entry = report['marts'][2]
    assert report['execution_ready'] is False and entry['execution_ready'] is False
    assert entry['within_days'] == [7] and entry['complete_through'] is None
    assert entry['observation_end_status'] == 'unconfirmed' and 'params' not in entry
    assert entry['generated_sql'].count('?') == 2
    assert entry['checks_status'] == 'not_run'
    assert entry['checks_required'] == [
        'recurrence_customer_unique', 'recurrence_insufficient_observation_excluded',
        'recurrence_monthly_repeat_count_lte_eligible_count',
    ]
