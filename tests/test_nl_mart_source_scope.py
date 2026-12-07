import sqlite3
from unittest.mock import Mock

import pytest

from db_explorer.mart_examples import batch_mart_examples
from db_explorer.source_store import SourceStore
from nl_mart.source_scope import (
    ConnectedSource,
    ScopeDecision,
    authorize_source,
    connected_snapshot,
    dispatch_scoped_request,
)


URL = 'https://explorer.fixture.test/'
UNCONNECTED = ScopeDecision(
    '아직 연결되지 않은 데이터예요. DB 탐색 화면의 소스 연결에서 관리자에게 연결을 요청해 주세요', URL,
)
CREDENTIAL_REFUSAL = ScopeDecision('Slack에서는 접속 정보를 다루지 않아요')
CONTEXT = {'source_id': 'shop', 'connection_name': '운영 DB',
           'tables': {'public.orders': ('id', 'total')}, 'metrics': ()}


def table(name, *columns):
    return {'schema': 'public', 'name': name, 'columns': [{'name': col} for col in columns]}


@pytest.fixture
def registry(tmp_path, monkeypatch):
    store = SourceStore(tmp_path / 'version.sqlite3', tmp_path / 'credential.key')
    config = {
        'name': '운영 DB',
        'status': 'connecting',
        'target_id': 'fixture-target',
        'connection': {'host': 'private.fixture.test', 'username': 'fixture_reader'},
        'tables': [table('orders', 'id', 'total', 'QuotedColumn'),
                   table('customers', 'id'), table('Orders', 'id')],
        'metrics': ['revenue'],
    }
    store.save('shop', config, actor='fixture-admin', expected_version=0,
               collection_credential='synthetic-collection-secret', load_status='active')
    store.save('warehouse', {**config, 'name': 'Warehouse',
                             'tables': [table('orders', 'warehouse_only'), table('inventory', 'id')]},
               actor='fixture-admin', expected_version=0, load_status='active')
    store.save('failed', config, actor='fixture-admin', expected_version=0, load_status='failed')
    for method in ('get_collection_credential', '_get_credential'):
        spy = Mock(side_effect=AssertionError('scope must never read credentials'))
        monkeypatch.setattr(store, method, spy)
    yield store, config
    store.get_collection_credential.assert_not_called()
    store._get_credential.assert_not_called()


@pytest.fixture
def ingress(registry, tmp_path):
    store, _ = registry
    raw_log = tmp_path / 'raw-request.log'
    persist = Mock(side_effect=raw_log.write_text)

    def prepare_request(text, scope):
        persist(text)
        return 'synthetic prepared request'

    def execute_request(prepared, scope):
        return f"데이터 출처: {scope['connection_name']} · 소스 {scope['source_id']}"

    prepare = Mock(side_effect=prepare_request)
    execute = Mock(side_effect=execute_request)
    snapshot = Mock(side_effect=lambda source_id: connected_snapshot(store, source_id))

    def dispatch(text, source_id='shop', relations=('public.orders',), metrics=()):
        return dispatch_scoped_request(text, source_id=source_id, relations=relations, metrics=metrics,
                                       snapshot=snapshot, explorer_url=URL, prepare=prepare, execute=execute)

    return dispatch, snapshot, prepare, execute, persist, raw_log


@pytest.mark.parametrize('text', [
    '<postgresql://reader:secret@db:5432/shop|DB>', 'dbname=shop host=db password=secret',
    'DB 주소: fixture', '비밀번호=secret', '192.0.2.10', 'server.fixture:5432',
    'jdbc:postgresql://fixture/shop', 'db:5432', '{"password": "fixture-secret"}',
    'reader:secret@db', '비밀번호：fixture-secret',
])
def test_credential_looking_text_has_zero_callbacks(ingress, text):
    dispatch, snapshot, prepare, execute, persist, raw_log = ingress
    assert dispatch(text) == CREDENTIAL_REFUSAL
    for callback in (snapshot, prepare, execute, persist):
        callback.assert_not_called()
    assert not raw_log.exists()


@pytest.mark.parametrize('source_id,relations,metrics,text', [
    ('unconnected', ['public.orders'], [], 'unknown DB request'),
    ('failed', ['public.orders'], [], 'failed DB request'),
    ('shop', ['private.orders'], [], 'unknown table request'),
    ('shop', ['public.inventory'], [], 'other selected source table request'),
    ('shop', ['public.Orders'], [], 'quoted table request'),
    ('shop', ['public.orders'], ['revenue'], 'unbound metric request'),
    ('shop', ['public.orders'], [], 'other.private.orders 조회'),
    ('shop', ['public.orders'], [], '"other" . "private" . "orders" 조회'),
    ('shop', ['public.orders'], [], 'public.customers 조회'),
    ('shop', [], [], 'unresolved table request'),
    (None, [], [], 'unresolved DB request'),
])
def test_unconnected_request_has_zero_work_or_raw_persistence(ingress, source_id, relations, metrics, text):
    dispatch, _, prepare, execute, persist, raw_log = ingress
    assert dispatch(text, source_id=source_id, relations=relations, metrics=metrics) == UNCONNECTED
    for callback in (prepare, execute, persist):
        callback.assert_not_called()
    assert not raw_log.exists()


def test_selected_metadata_and_source_display(ingress):
    dispatch, snapshot, prepare, execute, _, _ = ingress
    text = 'public.orders 합계'
    assert dispatch(text) == '데이터 출처: 운영 DB · 소스 shop'
    assert [call.args for call in snapshot.call_args_list] == [('shop',), ('shop',)]
    prepare.assert_called_once_with(text, CONTEXT)
    execute.assert_called_once_with('synthetic prepared request', CONTEXT)


def test_pinned_metric_requires_more_than_matching_wizard_metadata(registry, ingress):
    store, config = registry
    dispatch, _, prepare, execute, persist, raw_log = ingress
    mart = {
        'source_id': 'rees46', 'source_table': 'b2.app_events', 'mart_id': 'daily_event_totals',
        'operation': 'aggregate', 'adapter_revision': 'v21.6/b5-backend-80afe22588e0-runtime-1',
        'model_config_sha256': '1e57c114aaba878adee523ea73e0ed4d0d23043767f017a2cf59a3d625914a93',
    }
    example = batch_mart_examples(mart)
    assert example['status'] == 'ok'
    assert example['measures'] == ('b5_daily_event_count',)

    config = {**config, 'tables': [{**table('app_events', 'id'), 'schema': 'b2'}],
              'metrics': [mart]}
    for source_id in ('rees46', 'another_source'):
        store.save(source_id, config, actor='fixture-admin', expected_version=0, load_status='active')

    # The connected table is eligible even when wizard metadata resembles a
    # registered mart. A matching source ID and table cannot attest the metric.
    assert dispatch('b2.app_events 조회', source_id='rees46', relations=('b2.app_events',)) == (
        '데이터 출처: 운영 DB · 소스 rees46'
    )
    assert prepare.call_args.args[1]['metrics'] == ()
    assert execute.call_args.args[1]['metrics'] == ()
    for callback in (prepare, execute, persist):
        callback.reset_mock()
    raw_log.unlink()

    for source_id in ('rees46', 'another_source'):
        assert dispatch('b5_daily_event_count 조회', source_id=source_id, relations=('b2.app_events',),
                        metrics=example['measures']) == UNCONNECTED
    for callback in (prepare, execute, persist):
        callback.assert_not_called()
    assert not raw_log.exists()


@pytest.mark.parametrize('change,status', [
    ('suspend', 'suspended'),
    ('remove', 'active'),
    ('pending', 'connecting'),
    ('reattach', 'active'),
])
def test_fake_ingress_rechecks_real_store_before_execution(registry, ingress, change, status):
    store, config = registry
    dispatch, _, prepare, execute, _, _ = ingress

    def change_source(text, scope):
        tables = [table('customers', 'id')] if change == 'remove' else config['tables']
        store.save('shop', {**config, 'status': status, 'tables': tables}, actor='fixture-admin',
                   expected_version=1, collection_credential=None,
                   load_status=None if change == 'pending' else 'active')
        return 'stale prepared request'

    prepare.side_effect = change_source
    result = dispatch('public.orders 조회')
    if change == 'reattach':
        assert result == ScopeDecision('연결된 데이터가 변경되었어요. 다시 요청해 주세요', URL)
    else:
        assert result == UNCONNECTED
        assert dispatch('public.orders 재조회') == UNCONNECTED
    prepare.assert_called_once_with('public.orders 조회', CONTEXT)
    execute.assert_not_called()


def test_registry_exposes_only_successfully_loaded_current_version(registry):
    store, config = registry
    assert connected_snapshot(store, 'shop') == ConnectedSource(
        'shop', '운영 DB', (('public.orders', ('id', 'total')), ('public.customers', ('id',))), 1,
    )
    assert connected_snapshot(store, 'unknown') is None
    assert connected_snapshot(store, 'failed') is None
    assert authorize_source('public.orders 조회', source_id='shop', relations=['public.orders'],
                            metrics=[], snapshot=lambda key: connected_snapshot(store, key),
                            explorer_url=URL) == CONTEXT

    v2 = store.save('shop', config, actor='fixture-admin', expected_version=1, collection_credential=None)
    assert connected_snapshot(store, 'shop') is None
    store.record_load('shop', v2.version, 'active')
    assert connected_snapshot(store, 'shop').version == v2.version


@pytest.mark.parametrize('overrides', [
    {'status': None}, {'status': 'failed'}, {'tables': {}},
    {'tables': [table('orders', 'id'), table('orders', 'total')]},
    {'tables': [table('orders', None)]}, {'name': 'password=fixture-secret'},
])
def test_malformed_or_inactive_metadata_fails_closed(registry, ingress, overrides):
    store, config = registry
    dispatch, _, prepare, execute, persist, raw_log = ingress
    store.save('shop', {**config, **overrides}, actor='fixture-admin', expected_version=1,
               collection_credential=None, load_status='active')
    assert connected_snapshot(store, 'shop') is None
    assert dispatch('public.orders 조회') == UNCONNECTED
    for callback in (prepare, execute, persist):
        callback.assert_not_called()
    assert not raw_log.exists()


def test_version_change_during_metadata_lookup_fails_closed(registry, monkeypatch):
    store, config = registry
    read_load_state = store.load_state

    def suspend_during_lookup(source_id, version):
        state = read_load_state(source_id, version)
        store.save(source_id, {**config, 'status': 'suspended'}, actor='fixture-admin',
                   expected_version=version, collection_credential=None, load_status='active')
        return state

    monkeypatch.setattr(store, 'load_state', suspend_during_lookup)
    assert connected_snapshot(store, 'shop') is None


def test_store_read_failure_fails_closed(registry, ingress, monkeypatch):
    store, _ = registry
    dispatch, _, prepare, execute, persist, raw_log = ingress
    monkeypatch.setattr(store, 'get', Mock(side_effect=sqlite3.OperationalError('internal store error')))
    assert connected_snapshot(store, 'shop') is None
    assert dispatch('public.orders 조회') == UNCONNECTED
    for callback in (prepare, execute, persist):
        callback.assert_not_called()
    assert not raw_log.exists()


def test_snapshot_provider_failure_during_recheck_fails_closed(ingress):
    dispatch, snapshot, prepare, execute, _, _ = ingress
    source = snapshot.side_effect('shop')
    snapshot.side_effect = [source, RuntimeError('internal provider error')]
    assert dispatch('public.orders 조회') == UNCONNECTED
    prepare.assert_called_once_with('public.orders 조회', CONTEXT)
    execute.assert_not_called()
