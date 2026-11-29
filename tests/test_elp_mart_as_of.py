"""Verify explicit dimension timing is previewed, never inferred or executed."""
import sqlite3
from sqlite3 import dbapi2
from unittest.mock import Mock

import psycopg
import pytest

from generalization.cli import _load, _plan_file
from generalization.source_v2 import daily_aggregate, fanout, mart_plan, object_rank
from generalization.source_v2.validator import assess_safety
from test_elp_mart_plan import _plan
from test_elp_source_validate import _example


_AS_OF = b'    as_of: event_time\n'
_ISSUE = {'path': 'marts[0].as_of', 'reason': 'as_of_join_evidence_unconfirmed'}


def test_as_of_cli_displays_only_explicit_basis(tmp_path):
    raw = _example()
    assert raw.count(_AS_OF) == 1
    event_code, event = _plan(tmp_path, raw)
    current_code, current = _plan(tmp_path, raw.replace(_AS_OF, b'    as_of: current\n'))
    assert event_code == current_code == 3
    for code, report, basis in ((event_code, event, 'event_time'), (current_code, current, 'current')):
        entry = report['marts'][0]
        assert report['configuration_valid'] is True and entry['status'] == 'aggregate_preview'
        assert entry['as_of'] == basis and entry['checks_status'] == 'not_run'
        assert _ISSUE in entry['unresolved'] and 'as_of_join_evidence' in entry['checks_required']
        assert 'join_path_and_multiplicity' in entry['checks_required']
        assert any(item['reason'] == 'join_evidence_unconfirmed' for item in entry['unresolved'])
        assert entry['join_path'] is entry['generated_sql'] is None
        assert {key for key in entry if 'sql' in key} == {'generated_sql'}
        assert report['execution_ready'] is entry['execution_ready'] is False
        print(f'exit={code}; basis={basis}; {_ISSUE}; checks_status=not_run; join_path=null; '
              'SQL=null; execution_ready=false')
    assert event['marts'][1:] == current['marts'][1:]
    code, omitted = _plan(tmp_path, raw.replace(_AS_OF, b''))
    assert code == 3
    assert 'as_of' not in omitted['marts'][0] and 'checks_status' not in omitted['marts'][0]
    assert _ISSUE not in omitted['marts'][0]['unresolved']
    code, invalid = _plan(tmp_path, raw.replace(_AS_OF, b'    as_of: yesterday\n'))
    assert code == 2 and invalid['marts'] == []
    assert [item['path'] for item in invalid['errors']] == ['marts[0].as_of']


@pytest.mark.parametrize('basis', ['event_time', 'current'])
def test_as_of_plan_does_not_call_sql_or_join_paths(tmp_path, monkeypatch, basis):
    # Remove unrelated marts so even synthetic SQL renderers are forbidden in this run.
    import yaml

    raw = _example().replace(_AS_OF, f'    as_of: {basis}\n'.encode())
    config = _load(raw)
    config['marts'] = config['marts'][:1]
    path = tmp_path / 'source.yaml'
    path.write_text(yaml.safe_dump(config))
    forbidden = Mock(side_effect=AssertionError('plan attempted SQL or join work'))
    for target, attr in ((sqlite3, 'connect'), (dbapi2, 'connect'), (psycopg, 'connect'),
                         (daily_aggregate, 'generate_daily_aggregate'),
                         (daily_aggregate, '_generate_daily_fixture_for_monthly_rollup'),
                         (object_rank, 'generate_object_rank'), (mart_plan, 'generate_actor_sequence'),
                         (mart_plan, 'generate_repurchase_preview'), (fanout, 'decide_fanout')):
        monkeypatch.setattr(target, attr, forbidden)
    code, report = _plan_file(path)
    assert code == 3 and report['marts'][0]['checks_status'] == 'not_run'
    validation = assess_safety(config)
    config['marts'][0]['as_of'] = 'current' if basis == 'event_time' else 'event_time'
    stale = mart_plan.preview_marts(config, validation)
    assert stale['marts'] == []
    assert stale['errors'] == [{'path': '$', 'reason': 'validation_config_unbound'}]
    forbidden.assert_not_called()
    print(f'{basis}: DB, SQL generation and join checks calls=0; mismatched validation refused')


def test_as_of_does_not_enable_rank_or_override_filter_and_period(tmp_path):
    from test_elp_mart_plan_rank_generation import SYNTHETIC

    # A formerly renderable rank must stay unsupported when it requests an as-of join.
    code, rank = _plan(tmp_path, SYNTHETIC + b'    as_of: current\n')
    (entry,) = rank['marts']
    assert code == 3 and entry['status'] == 'operator_not_planned'
    assert entry['as_of'] == 'current' and entry['checks_status'] == 'not_run'
    assert entry['unresolved'] == [_ISSUE]
    assert entry['generated_sql'] is entry['join_path'] is None
    assert 'rank_check_sql' not in entry and entry['execution_ready'] is False

    raw = _example().replace(_AS_OF, _AS_OF + b'    filter: price > 0\n    period: 2019-10-01..2019-10-24\n')
    code, restricted = _plan(tmp_path, raw)
    entry = restricted['marts'][0]
    assert code == 3 and entry['status'] == 'operator_not_planned'
    assert entry['unresolved'] == [
        {'path': 'marts[0].period', 'reason': 'mart_period_not_supported'},
        {'path': 'marts[0].filter', 'reason': 'mart_filter_not_supported'},
    ]
    assert 'as_of' not in entry and 'checks_status' not in entry
    assert entry['generated_sql'] is entry['join_path'] is None and entry['execution_ready'] is False
    print('as-of rank unplanned; filter and period retain their existing refusal output')
