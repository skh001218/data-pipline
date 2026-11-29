"""Verify declared route display without treating it as join evidence."""
import sqlite3
from sqlite3 import dbapi2
from unittest.mock import Mock

import psycopg
import pytest
import yaml

from generalization.cli import _load, _plan_file
from generalization.source_v2 import daily_aggregate, fanout, mart_plan
from generalization.source_v2.validator import assess_safety
from test_elp_mart_plan import _plan
from test_elp_source_validate import _example


_ROUTE = [
    {'from': 'order_items.order_id', 'to': 'orders.order_id'},
    {'from': 'orders.customer_id', 'to': 'customers.customer_id'},
]


def _bound_example():
    # Use the existing literal revenue binding; other measures are still unbound.
    return _example().replace(b'measures: [actors, revenue, orders]', b'measures: [revenue]', 1)


@pytest.mark.parametrize('basis', ['event_time', 'current'])
def test_declared_route_cli(tmp_path, basis):
    raw = _bound_example().replace(b'as_of: event_time', f'as_of: {basis}'.encode(), 1)
    ambiguous = raw.replace(b'relationships:\n', b'relationships:\n  - order_items.order_id -> customers.customer_id\n', 1)
    disconnected = raw.replace(b'  - orders.customer_id     -> customers.customer_id\n', b'', 1)
    for candidate, route, reason in ((raw, _ROUTE, None),
                                      (disconnected, None, 'declared_join_path_missing'),
                                      (ambiguous, None, 'declared_join_path_ambiguous')):
        assert (candidate == raw) == (reason is None)
        code, report = _plan(tmp_path, candidate)
        entry = report['marts'][0]
        assert code == 3 and report['configuration_valid'] is True
        assert entry['as_of'] == basis and entry['checks_status'] == 'not_run'
        assert {'path': 'marts[0].as_of', 'reason': 'as_of_join_evidence_unconfirmed'} in entry['unresolved']
        assert entry['join_path'] == route
        assert entry.get('join_path_scope') == ('declared_only' if route else None)
        assert entry['generated_sql'] is None and report['execution_ready'] is entry['execution_ready'] is False
        assert {k for k in entry if 'sql' in k} == {'generated_sql'}
        assert 'join_data_check' not in entry
        if reason:
            assert {'path': 'marts[0].by[0]', 'reason': reason} in entry['unresolved']
        print(f'{basis}: exit={code}; join_path={route}; scope={entry.get("join_path_scope")}; '
              f'reason={reason}; checks=not_run; SQL=null; execution_ready=false')


def test_declared_route_never_executes_or_uses_unbound_validation(tmp_path, monkeypatch):
    config = _load(_bound_example())
    config['marts'] = config['marts'][:1]
    path = tmp_path / 'source.yaml'
    path.write_text(yaml.safe_dump(config))
    forbidden = Mock(side_effect=AssertionError('plan attempted database, SQL generation, or join checks'))
    for module, attr in ((sqlite3, 'connect'), (dbapi2, 'connect'), (psycopg, 'connect'),
                         (fanout, 'decide_fanout'), (daily_aggregate, 'generate_daily_aggregate'),
                         (daily_aggregate, '_generate_daily_fixture_for_monthly_rollup')):
        monkeypatch.setattr(module, attr, forbidden)
    code, report = _plan_file(path)
    assert code == 3 and report['marts'][0]['join_path'] == _ROUTE
    validated = assess_safety(config)
    for field, value in (('filter', 'price > 0'), ('period', '2019-10-01..2019-10-24')):
        limited = _load(path.read_bytes())
        limited['marts'][0][field] = value
        assert mart_plan.preview_marts(limited, validated)['errors'] == [
            {'path': '$', 'reason': 'validation_config_unbound'},
        ]
        (entry,) = mart_plan.preview_marts(limited, assess_safety(limited))['marts']
        assert entry['unresolved'] == [{'path': f'marts[0].{field}', 'reason': f'mart_{field}_not_supported'}]
        assert entry['join_path'] is entry['generated_sql'] is None
    forbidden.assert_not_called()
    print('DB, SQL generation, join check calls=0; validation binding and both restrictions preserved')
