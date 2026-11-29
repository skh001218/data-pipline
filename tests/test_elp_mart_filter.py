"""Test full-string filter validation and the render-only boundary."""
from datetime import date
from unittest.mock import Mock

import pytest

from generalization.cli import _load
from generalization.source_v2 import actor_sequence, daily_aggregate, mart_plan, object_rank, recurrence
from generalization.source_v2.validator import assess_safety
from test_elp_mart_period import _declare
from test_elp_mart_plan import _plan
from test_elp_mart_plan_daily_generation import SYNTHETIC as DAILY
from test_elp_mart_plan_rank_generation import SYNTHETIC as RANK
from test_elp_source_validate import _example, _run


def _filter(raw, name, value):
    # Reuse the fixture insertion helper with a unique in-memory marker.
    return _declare(raw, name, b'FILTER_TEST_MARKER').replace(b'period: FILTER_TEST_MARKER', b'filter: ' + value)


@pytest.mark.parametrize('value', [b'price > 0', b'price >= 2 and price <= 10 or price is null',
                                  b'price IN (1, 20) AND price <> 5 or price = 3 and price < 30'])
def test_filter_syntax_valid_but_not_rendered(tmp_path, value):
    raw = _filter(DAILY, 'daily_event_totals', value)
    vc, validation = _run(tmp_path, raw)
    pc, report = _plan(tmp_path, raw)
    assert vc == pc == 3 and validation['configuration_valid'] and validation['errors'] == []
    assert report['execution_ready'] is False
    (entry,) = report['marts']
    assert entry['execution_ready'] is False and entry['generated_sql'] is None
    assert entry['unresolved'] == [{'path': 'marts[0].filter', 'reason': 'mart_filter_not_supported'}]
    print(f'{value.decode()}: validate={vc}; plan={pc}; SQL=null; {entry["unresolved"]}; execution_ready=false')


@pytest.mark.parametrize('value', [b'price >', b'price in ()', b'price in (1,)', b'price is not null',
                                   b'price > 0 and', b'price > 0 trailing', b'(price > 0)',
                                   b'price + 1 > 0', b'price > other', b'price in (select id)',
                                   b'price > 0; ignored', b'price > 0 -- ignored', b'"price > 0\\n"',
                                   b'price in (1)or price=2', b'price > 0or price=2', b'[price, 0]'])
def test_filter_rejects_incomplete_or_unconfirmed_syntax(tmp_path, value):
    raw = _filter(DAILY, 'daily_event_totals', value)
    vc, validation = _run(tmp_path, raw)
    pc, report = _plan(tmp_path, raw)
    reason = 'type: string' if value.startswith(b'[') else 'invalid_mart_filter_syntax'
    assert vc == pc == 2 and not validation['configuration_valid']
    assert report['errors'] == validation['errors'] == [{'path': 'marts[0].filter', 'reason': reason}]
    assert report['marts'] == []
    print(f'{value!r}: validate={vc}; plan={pc}; {reason}; marts=[]')


@pytest.mark.parametrize(('raw_factory', 'name', 'generate', 'error'), [
    (lambda: DAILY, 'daily_event_totals', daily_aggregate.generate_daily_aggregate, 'unsupported_synthetic_aggregate'),
    (lambda: DAILY.replace(b'[day]', b'[month]'), 'daily_event_totals',
     daily_aggregate._generate_daily_fixture_for_monthly_rollup, 'unsupported_synthetic_aggregate'),
    (lambda: RANK, 'top_objects', object_rank.generate_object_rank, 'unsupported_synthetic_rank'),
    (_example, 'view_to_paid_funnel', actor_sequence.generate_actor_sequence, 'unsupported_synthetic_sequence'),
    (_example, 'repurchase_30d', recurrence.generate_repurchase_preview, 'unsupported_synthetic_recurrence'),
    (_example, 'repurchase_30d', lambda cfg, name: recurrence.generate_repurchase(
        cfg, name, complete_through=date(2020, 2, 1)), 'unsupported_synthetic_recurrence'),
])
def test_existing_generators_never_ignore_filter(tmp_path, raw_factory, name, generate, error):
    raw = raw_factory()
    assert generate(_load(raw), name).sql  # Confirm the exact same mart can render without filter.
    limited = _filter(raw, name, b'price > 0')
    code, plan = _plan(tmp_path, limited)
    baseline_code, baseline = _plan(tmp_path, raw)
    index, entry = next((i, mart) for i, mart in enumerate(plan['marts']) if mart['name'] == name)
    assert code == baseline_code == 3 and plan['configuration_valid']
    assert entry['generated_sql'] is None and entry['execution_ready'] is False
    assert {key for key in entry if 'sql' in key or key.startswith('checks_')} == {'generated_sql'}
    assert plan['marts'][:index] + plan['marts'][index+1:] == baseline['marts'][:index] + baseline['marts'][index+1:]
    with pytest.raises(ValueError, match=f'^{error}$'):
        generate(_load(limited), name)
    print(f'{entry["op"]}/{name}: filterless={baseline["marts"][index]["status"]}; '
          f'filtered SQL/check SQL absent; direct={error}')


def test_filter_and_period_report_both_reasons_without_calling_generators(monkeypatch):
    name = 'daily_event_totals'
    config = _load(_filter(_declare(DAILY, name), name, b'price > 0'))
    forbidden = Mock(side_effect=AssertionError('unexpected query generation'))
    monkeypatch.setattr(daily_aggregate, 'generate_daily_aggregate', forbidden)
    report = mart_plan.preview_marts(config, assess_safety(config))
    (entry,) = report['marts']
    assert entry['unresolved'] == [
        {'path': 'marts[0].period', 'reason': 'mart_period_not_supported'},
        {'path': 'marts[0].filter', 'reason': 'mart_filter_not_supported'},
    ]
    assert entry['generated_sql'] is None and entry['execution_ready'] is False
    forbidden.assert_not_called()
