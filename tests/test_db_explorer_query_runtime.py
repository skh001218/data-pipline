"""Validate installation query options and fail-closed realtime metadata masks."""
from types import SimpleNamespace

import pytest

from db_explorer import query_clickhouse, query_postgres
from db_explorer.catalog_read import build_reader
from db_explorer.runtime_auth import _query_options
from db_explorer.targets import TargetRegistry, UnknownTargetError


@pytest.fixture
def registry():
    def entry(id, tab, engine, database, port):
        return dict(id=id, tab=tab, name=id, engine=engine, database=database,
                    host='fixture', port=port, tls='disable')

    return TargetRegistry([
        entry('ops', 'operational', 'postgresql', 'ops', 5432),
        entry('batch', 'mart', 'postgresql', 'batch', 5432),
        entry('realtime', 'mart', 'clickhouse', 'rt', 8123),
        entry('other', 'mart', 'clickhouse', 'scratch', 8123),
    ])


def test_query_installation_is_off_without_an_explicit_list(registry):
    assert _query_options(registry, [], []) == {}
    for unsupported in (['ops'], ['other'], ['batch', 'batch'], None):
        with pytest.raises(ValueError):
            _query_options(registry, unsupported, [])
    with pytest.raises(UnknownTargetError):
        _query_options(registry, ['bogus'], [])


def test_query_engine_dispatch_uses_target_specific_masks_and_preserves_bigint(registry, monkeypatch):
    calls = []

    def capture(handle, sql, *, masks):
        calls.append((handle, sql, masks))
        return {'rows': [[9_007_199_254_740_993]]}

    monkeypatch.setattr(query_postgres, 'run_query', capture)
    monkeypatch.setattr(query_clickhouse, 'run_query', capture)
    rules = [dict(connection='batch', schema='b5_fixture', table='gold', columns=['amount_minor_sum']),
             dict(connection='realtime', schema='rt', table='events_1m', columns=['result'])]
    options = _query_options(registry, ['batch', 'realtime'], rules)
    batch, realtime, ops = (registry.resolve(key) for key in ('batch', 'realtime', 'ops'))
    assert options['query_targets'](batch) and options['query_targets'](realtime)
    assert not options['query_targets'](ops)
    assert options['query_relations'](batch) == [{'schema': 'b5_fixture', 'name': 'gold'}]
    assert len(options['query_relations'](realtime)) == 4 and not options['query_relations'](ops)
    batch_handle = SimpleNamespace(connection=object())
    rt_handle = object()
    assert options['query_runner'](batch, batch_handle, 'SELECT fixture')['rows'] == [['9007199254740993']]
    options['query_runner'](realtime, rt_handle, 'SELECT fixture')
    assert calls == [(batch_handle.connection, 'SELECT fixture', {('b5_fixture', 'gold'): {'amount_minor_sum'}}),
                     (rt_handle, 'SELECT fixture', {('rt', 'events_1m'): {'result'}})]


def test_fixed_window_read_does_not_disclose_masked_metadata(registry):
    target = registry.resolve('realtime')
    rules = [dict(connection='realtime', schema='rt', table='events_1m', columns=['job_version'])]
    read = build_reader(registry, rules)
    # An object with no ClickHouse methods proves the rejection is evaluated before any DB call.
    assert read(target, object(), 'rt.latest', {'name': 'rt.events_1m'}) == {
        'status': 'unavailable', 'reason': 'masked_window_metadata',
    }
