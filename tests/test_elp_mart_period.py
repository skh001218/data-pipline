"""Verify the documented period syntax and fail-closed plan/generator boundaries."""
from datetime import date
import re

import pytest

from generalization.cli import _load
from generalization.source_v2 import actor_sequence, daily_aggregate, object_rank, recurrence
from test_elp_mart_plan import _plan
from test_elp_mart_plan_daily_generation import SYNTHETIC as DAILY
from test_elp_mart_plan_rank_generation import SYNTHETIC as RANK
from test_elp_source_validate import _example, _run


_PERIOD = b'2019-10-01..2019-10-24'
_BLOCKED = 'mart_period_not_supported'


def _declare(raw, name, value=_PERIOD):
    # Insert the optional field into exactly one fixture mart without changing the rest.
    line = re.compile(rb'^( +)- name: ' + name.encode() + rb'\n', re.MULTILINE)
    def add_period(match: re.Match[bytes]) -> bytes:
        return match.group(0) + match.group(1) + b'  period: ' + value + b'\n'

    result, count = line.subn(add_period, raw)
    assert count == 1
    return result


def test_documented_period_validates_without_execution_semantics(tmp_path):
    raw = _declare(_example(), 'monthly_kpi_by_tier')
    validate_code, validation = _run(tmp_path, raw)
    plan_code, plan = _plan(tmp_path, raw)
    baseline_code, baseline = _plan(tmp_path, _example())
    assert validate_code == plan_code == baseline_code == 3
    assert validation['configuration_valid'] is True and validation['errors'] == []
    assert not validation['execution_ready'] and not plan['execution_ready']
    entry = plan['marts'][0]
    assert entry['generated_sql'] is None and entry['execution_ready'] is False
    assert entry['unresolved'] == [{'path': 'marts[0].period', 'reason': _BLOCKED}]
    # Only the mart declaring a period is blocked; neighboring previews are unchanged.
    assert plan['marts'][1:] == baseline['marts'][1:]
    print(f'documented {_PERIOD.decode()}: validate={validate_code}; plan={plan_code}; '
          f'unresolved={entry["unresolved"]}; SQL=null; execution_ready=false')
    print(f'without period: plan={baseline_code}; '
          f'statuses={[mart["status"] for mart in baseline["marts"]]}')


@pytest.mark.parametrize(('value', 'reason'), [
    (b'2019-02-29..2019-03-01', 'invalid_mart_period_date'),
    (b'2019-10-24..2019-10-01', 'mart_period_reversed'),
    (b'2019-1-01..2019-10-24', 'invalid_mart_period_format'),
    (b'"2019-10-01..2019-10-24 "', 'invalid_mart_period_format'),
    (b'[2019-10-01, 2019-10-24]', 'type: string'),
])
def test_invalid_period_refused_at_the_mart_path(tmp_path, value, reason):
    raw = _declare(DAILY, 'daily_event_totals', value)
    validate_code, validation = _run(tmp_path, raw)
    plan_code, plan = _plan(tmp_path, raw)
    assert validate_code == plan_code == 2
    assert validation['errors'] == plan['errors'] == [{'path': 'marts[0].period', 'reason': reason}]
    assert not validation['configuration_valid'] and plan['marts'] == []
    print(f'{value.decode()}: validate={validate_code}; plan={plan_code}; {reason}; marts=[]')


def test_equal_leap_day_period_is_valid(tmp_path):
    code, report = _run(tmp_path, _declare(DAILY, 'daily_event_totals', b'2020-02-29..2020-02-29'))
    assert code == 3 and report['configuration_valid'] is True and not report['execution_ready']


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
def test_period_never_leaks_unbounded_sql(tmp_path, raw_factory, name, generate, error):
    raw = raw_factory()
    assert generate(_load(raw), name).sql  # Same fixture really is generatable without period.
    limited = _declare(raw, name)
    code, plan = _plan(tmp_path, limited)
    index, entry = next((i, mart) for i, mart in enumerate(plan['marts']) if mart['name'] == name)
    assert code == 3 and plan['configuration_valid'] is True
    assert not entry['execution_ready'] and entry['generated_sql'] is None
    assert {key for key in entry if 'sql' in key or key.startswith('checks_')} == {'generated_sql'}
    assert entry['unresolved'] == [{'path': f'marts[{index}].period', 'reason': _BLOCKED}]
    with pytest.raises(ValueError, match=f'^{error}$'):
        generate(_load(limited), name)
    print(f'{entry["op"]}/{name}: plan={code}; SQL/check SQL absent; direct={error}')
