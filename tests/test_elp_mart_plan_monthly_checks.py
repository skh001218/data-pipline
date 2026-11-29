"""Verify the monthly check plan is render-only and bound to the fixed fixture."""
from dataclasses import replace
import sqlite3
from sqlite3 import dbapi2
from unittest.mock import Mock

import pytest

from generalization.cli import _load, _plan_file
from generalization.source_v2 import daily_aggregate, daily_aggregate_candidate, monthly_additive
from generalization.source_v2.mart_plan import preview_marts
from generalization.source_v2.validator import assess_safety
from test_elp_mart_plan import _plan
from test_elp_mart_plan_daily_generation import SYNTHETIC


_MONTH = SYNTHETIC.replace(b'grains: [day]', b'grains: [month]')
_CHECKS = [
    'synthetic_daily_grain_unique',
    'synthetic_daily_totals_match_raw_events',
    'synthetic_monthly_count_matches_daily',
    'synthetic_monthly_amount_matches_daily',
]


def test_monthly_cli_exposes_check_plan_without_sql(tmp_path):
    code, report = _plan(tmp_path, _MONTH)
    (entry,) = report['marts']
    assert code == 3 and report['plan_status'] == 'offline_preview'
    assert report['execution_ready'] is entry['execution_ready'] is False
    assert entry['status'] == 'aggregate_preview' and entry['grains'] == ['month']
    assert entry['generated_sql'] is None and 'generated_sql_dialect' not in entry
    assert entry['checks_status'] == 'not_run'
    assert entry['checks_required'][-len(_CHECKS):] == _CHECKS
    print(f'month supported: exit={code}; checks={entry["checks_required"]}; '
          f'checks_status={entry["checks_status"]}; SQL={entry["generated_sql"]}; execution_ready=False')


@pytest.mark.parametrize(('old', 'new'), [
    (b'{amount_minor: amount_minor}', b'{amount_minor: another_column}'),
    (b'[month]', b'[day, month]'),
    (b'[event_count, amount_minor_sum]', b'[event_count]'),
])
def test_monthly_cli_withholds_fixture_checks_for_unsupported_declarations(tmp_path, old, new):
    code, report = _plan(tmp_path, _MONTH.replace(old, new))
    (entry,) = report['marts']
    assert code == 3 and report['configuration_valid'] is True
    assert entry['generated_sql'] is None and entry['execution_ready'] is False
    assert 'checks_status' not in entry and not set(entry['checks_required']).intersection(_CHECKS)
    print(f'month unsupported {new!r}: exit={code}; fixture checks absent; SQL=None; execution_ready=False')


def test_monthly_plan_never_executes_and_rejects_unbound_evidence(tmp_path, monkeypatch):
    config = _load(_MONTH)
    validation = assess_safety(config)
    name = 'daily_event_totals'
    model = daily_aggregate._generate_daily_fixture_for_monthly_rollup(config, name)
    assert model.definition_identity is not None
    path = tmp_path / 'source.yaml'
    path.write_bytes(_MONTH)
    forbidden = Mock(side_effect=AssertionError('plan attempted runtime work'))
    # Block both SQLite entry points and the actual aggregation and check functions.
    for module, member in (
        (sqlite3, 'connect'), (dbapi2, 'connect'),
        (monthly_additive, 'summarize_synthetic_monthly_additive'),
        (monthly_additive, 'summarize_synthetic_monthly_additive_with_coverage'),
        (monthly_additive, 'prepare_daily_aggregate'), (monthly_additive, '_roll_up'),
        (monthly_additive, '_checked_roll_up'), (daily_aggregate_candidate, '_expected_rows'),
        (daily_aggregate_candidate, 'gate_candidate_grain'),
    ):
        monkeypatch.setattr(module, member, forbidden)
    code, report = _plan_file(path)
    assert code == 3 and report['marts'][0]['checks_status'] == 'not_run'
    assert report['marts'][0]['generated_sql'] is None
    changed = _load(_MONTH.replace(b'FIXTURE_UNUSED', b'OTHER_UNUSED'))
    unbound = preview_marts(changed, validation)
    assert unbound['marts'] == []
    assert unbound['errors'] == [{'path': '$', 'reason': 'validation_config_unbound'}]
    stale = replace(model, definition_identity=replace(model.definition_identity, definition_config_sha256='0' * 64))
    monkeypatch.setattr(daily_aggregate, '_generate_daily_fixture_for_monthly_rollup', lambda *_: stale)
    code, report = _plan_file(path)
    (entry,) = report['marts']
    assert code == 3 and entry['generated_sql'] is None
    assert 'checks_status' not in entry and not set(entry['checks_required']).intersection(_CHECKS)
    assert {'path': 'marts[0]', 'reason': 'generated_definition_mismatch'} in entry['unresolved']
    forbidden.assert_not_called()
    print('SQLite, aggregation and check calls=0; stale validation/model did not expose monthly checks')
