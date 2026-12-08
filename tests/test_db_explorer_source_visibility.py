"""Ordinary Explorer admission and catalog scope using local doubles."""

from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from db_explorer import pg_catalog
from db_explorer.admission import Admission, Rejected
from db_explorer.catalog_read import build_reader
from db_explorer.targets import TargetRegistry
from test_db_explorer_pg_catalog import reader, server  # noqa: F401


ROOT = '/api/explorer/'
SESSION = {'role': 'user', 'email': 'reader@example.test'}
ORDERS = ('Sales', 'Orders')
ITEMS = ('Sales', 'Order Items')
PRIVATE = ('Sales', 'Private')


@pytest.fixture
def registry():
    operational = dict(name='Source', engine='postgresql', tab='operational', host='source.example.test',
                       port=5432, database='source', tls='verify-full')
    return TargetRegistry([
        dict(operational, id='source'), dict(operational, id='stopped'),
        dict(operational, id='unloaded'), dict(operational, id='mart', tab='mart'),
    ])


@pytest.fixture
def explorer(registry):
    scope = {'source': (ORDERS, ITEMS), 'unloaded': (), 'uninstalled': (ORDERS,), 'mart': (ORDERS,)}
    handle = Mock()
    connector = Mock(return_value=handle)
    reader = Mock(return_value={'schemas': []})
    runner = Mock()
    query_targets = Mock(return_value=True)
    store = SimpleNamespace(session_key=lambda token: token, user_session_active=lambda key: key == b'session')
    admission = Admission(store, registry, connector, reader, current_scope=lambda: scope,
                          query_runner=runner, query_targets=query_targets)

    def dispatch(route, payload=None):
        return admission.dispatch('GET' if payload is None else 'POST', ROOT + route,
                                  SESSION, b'session', payload)[:2]

    try:
        yield SimpleNamespace(dispatch=dispatch, scope=scope, handle=handle, connector=connector,
                              reader=reader, runner=runner, query_targets=query_targets)
    finally:
        admission.leases.close()


def _credentials(target='source', **extra):
    return {'id': target, 'username': 'reader', 'password': 'stub', **extra}


def test_only_active_installed_sources_are_listed_or_connected(explorer, registry):
    dispatch = explorer.dispatch
    assert dispatch('connections') == (200, {'connections': [
        {'id': 'source', 'name': 'Source', 'engine': 'postgresql', 'tab': 'operational'},
        {'id': 'mart', 'name': 'Source', 'engine': 'postgresql', 'tab': 'mart'},
    ]})
    for target in ('stopped', 'unloaded', 'uninstalled'):
        assert dispatch('connect', _credentials(target)) == (404, {'error': 'unknown_target'})
    assert dispatch('connect', dict(_credentials(), id={'host': 'example.test'})) == (404, {'error': 'unknown_target'})
    assert dispatch('connect', _credentials(host='example.test', port=5432)) == (400, {'error': 'invalid_request'})
    explorer.connector.assert_not_called()
    assert dispatch('connect', _credentials()) == (200, {'status': 'connected', 'id': 'source', 'tls': 'verify-full'})
    explorer.connector.assert_called_once_with(registry.resolve('source'), 'reader', 'stub')


def test_lease_checks_current_source_on_read_and_query(explorer):
    dispatch = explorer.dispatch
    tree = {'id': 'source', 'op': 'pg.tree', 'args': {}}
    query = {'id': 'source', 'sql': 'SELECT 1'}
    assert dispatch('read', tree) == (409, {'error': 'connection_required'})
    assert dispatch('connect', _credentials())[0] == 200
    assert dispatch('read', tree) == (200, {'data': {'schemas': []}})
    assert dispatch('query', query) == (404, {'error': 'not_found'})
    explorer.reader.reset_mock()

    del explorer.scope['source']
    assert dispatch('read', tree) == (404, {'error': 'unknown_target'})
    assert dispatch('query', query) == (404, {'error': 'unknown_target'})
    explorer.reader.assert_not_called()
    explorer.runner.assert_not_called()
    explorer.query_targets.assert_not_called()


def test_scope_changes_in_flight_discard_read_and_connect_results(explorer):
    dispatch = explorer.dispatch
    assert dispatch('connect', _credentials())[0] == 200

    def narrow(*args):
        explorer.scope['source'] = (ITEMS,)
        return {'old_scope': True}

    explorer.reader.side_effect = narrow
    assert dispatch('read', {'id': 'source', 'op': 'pg.tree', 'args': {}}) == (404, {'error': 'unknown_target'})

    new_handle = Mock()

    def stop(*args):
        del explorer.scope['source']
        return new_handle

    explorer.connector.side_effect = stop
    assert dispatch('connect', _credentials()) == (404, {'error': 'unknown_target'})
    new_handle.close.assert_called_once_with()


def _relation(object_id, pair, *, kind='table', catalog_kind='r'):
    return {'id': object_id, 'schema': pair[0], 'name': pair[1], 'kind': kind, 'catalog_kind': catalog_kind}


@pytest.fixture
def catalog(registry, monkeypatch):
    orders = _relation('table:1', ORDERS)
    items = _relation('table:2', ITEMS, catalog_kind='p')
    private = _relation('table:3', PRIVATE)
    view = _relation('view:4', ORDERS, kind='view', catalog_kind='v')
    foreign = _relation('table:5', ('Sales', 'External'), catalog_kind='f')
    routine = {'id': 'function:6', 'kind': 'function', 'schema': 'Sales', 'name': 'Orders'}
    schema = {'id': 'schema:7', 'kind': 'schema', 'name': 'Sales'}
    objects = {obj['id']: obj for obj in (orders, items, private, view, foreign, routine, schema)}
    scope = {'source': (ORDERS, ITEMS, ('Sales', 'External'))}
    tree = {'database': 'source', 'schemas': [
        {'id': schema['id'], 'name': 'Sales', 'tables': [orders, items, private, foreign],
         'views': [view], 'functions': [routine], 'procedures': [], 'counts': {'tables': 4}},
        {'id': 'schema:8', 'name': 'Other', 'tables': [_relation('table:9', ('Other', ORDERS[1]))],
         'views': [], 'functions': [], 'procedures': [], 'counts': {'tables': 1}},
    ]}
    cursor = Mock()

    def execute(sql, args=()):
        if args:
            oid, *kind = args
            obj = objects.get(f'{kind[0] if kind else "schema"}:{oid}')
            cursor.fetchone.return_value = obj
        return cursor

    cursor.execute.side_effect = execute
    monkeypatch.setattr(pg_catalog, '_cursor', lambda connection: nullcontext(cursor))
    monkeypatch.setattr(pg_catalog, 'tree', Mock(return_value=tree))
    handle = SimpleNamespace(connection=object())
    read = build_reader(registry, [dict(connection='source', schema=ORDERS[0], table=ORDERS[1],
                                        columns=['total'])], current_scope=lambda: scope)

    def run(op, object_id=None):
        args = {} if object_id is None else {'object_id': object_id}
        return read(registry.resolve('source'), handle, 'pg.' + op, args)

    return SimpleNamespace(run=run, objects=objects, scope=scope, tree=tree)


def test_tree_narrows_exact_tables_and_recomputes_counts(catalog):
    first = catalog.run('tree')
    assert first == {'database': 'source', 'schemas': [
        {'id': 'schema:7', 'name': 'Sales', 'tables': [catalog.objects['table:1'], catalog.objects['table:2']],
         'views': [], 'functions': [], 'procedures': [],
         'counts': {'tables': 2, 'views': 0, 'functions': 0, 'procedures': 0}},
    ]}
    assert catalog.tree['schemas'][0]['counts'] == {'tables': 4}
    catalog.scope['source'] = (ITEMS,)
    schema, = catalog.run('tree')['schemas']
    assert [obj['id'] for obj in schema['tables']] == ['table:2']
    assert schema['counts']['tables'] == 1


@pytest.mark.parametrize('op', ['describe', 'definition', 'relationships', 'stats', 'preview', 'exact_count'])
def test_direct_ids_require_a_current_verified_table(catalog, monkeypatch, op):
    result = {'constraints': []}
    if op == 'relationships':
        result = {'incoming': [], 'outgoing': [], 'references': []}
    operation = Mock(return_value=result)
    monkeypatch.setattr(pg_catalog, op, operation)
    for object_id in ('table:3', 'view:4', 'table:5', 'function:6', 'schema:7', 'table:999'):
        with pytest.raises(Rejected, match='^object_not_found$'):
            catalog.run(op, object_id)
    with pytest.raises(Rejected, match='^invalid_object_id$'):
        catalog.run(op, 'table:4294967296')
    operation.assert_not_called()
    assert catalog.run(op, 'table:1') == result
    catalog.scope['source'] = (ITEMS,)
    with pytest.raises(Rejected, match='^object_not_found$'):
        catalog.run(op, 'table:1')
    operation.assert_called_once()


def test_preview_checks_locked_identity_and_preserves_masks(catalog, monkeypatch):
    def preview(connection, *, object_id, masked_columns, mask_for):
        assert masked_columns == ()
        return mask_for(catalog.objects[object_id])

    monkeypatch.setattr(pg_catalog, 'preview', preview)
    assert catalog.run('preview', 'table:1') == {'total'}

    def moved(connection, *, object_id, masked_columns, mask_for):
        return mask_for({**catalog.objects[object_id], 'name': PRIVATE[1]})

    monkeypatch.setattr(pg_catalog, 'preview', moved)
    with pytest.raises(Rejected, match='^object_changed$'):
        catalog.run('preview', 'table:1')


def test_relationships_do_not_disclose_unselected_endpoints(catalog, monkeypatch):
    selected = {'source': catalog.objects['table:1'], 'target': catalog.objects['table:2']}
    hidden = {'source': catalog.objects['table:3'], 'target': catalog.objects['table:1']}
    monkeypatch.setattr(pg_catalog, 'relationships', Mock(
        return_value={'incoming': [hidden], 'outgoing': [selected], 'references': []},
    ))
    assert catalog.run('relationships', 'table:1') == {'incoming': [], 'outgoing': [selected], 'references': []}
    catalog.scope['source'] = (ORDERS,)
    assert catalog.run('relationships', 'table:1') == {'incoming': [], 'outgoing': [], 'references': []}


@pytest.mark.parametrize('empty_scope', [{}, None])
def test_no_active_scope_warns_without_disclosing_operating_target(registry, empty_scope):
    scope = Mock(return_value=empty_scope)
    admission = Admission(None, registry, Mock(), current_scope=scope)
    assert admission.dispatch('GET', ROOT + 'connections', SESSION, b'session', None) == (
        200, {'connections': [{'id': 'mart', 'name': 'Source', 'engine': 'postgresql', 'tab': 'mart'}],
              'operationalStatus': 'no_active_source'}, [],
    )
    assert admission.dispatch('POST', ROOT + 'connect', SESSION, b'session', _credentials()) == (
        404, {'error': 'unknown_target'}, [],
    )
    admission.connector.assert_not_called()


def test_failed_scope_lookup_fails_closed(registry):
    scope = Mock(side_effect=RuntimeError('internal diagnostics'))
    read = build_reader(registry, [], current_scope=scope)
    admission = Admission(None, registry, Mock(), read, current_scope=scope)
    assert admission.dispatch('GET', ROOT + 'connections', SESSION, b'session', None) == (
        200, {'connections': [{'id': 'mart', 'name': 'Source', 'engine': 'postgresql', 'tab': 'mart'}],
              'operationalStatus': 'no_active_source'}, [],
    )
    assert admission.dispatch('POST', ROOT + 'connect', SESSION, b'session', _credentials()) == (
        404, {'error': 'unknown_target'}, [],
    )
    with pytest.raises(Rejected, match='^object_not_found$'):
        read(registry.resolve('source'), None, 'pg.tree', {})
    admission.connector.assert_not_called()


def test_live_catalog_scope_narrows_existing_lease(registry, reader):
    parent = ('Ops Space', 'Parent')
    line_item = ('Other', 'Line"Item')
    scope = {'source': (parent, line_item)}

    def current_scope():
        return scope

    handle = SimpleNamespace(connection=reader, close=Mock())
    connector = Mock(return_value=handle)
    store = SimpleNamespace(session_key=lambda token: token, user_session_active=lambda key: key == b'session')
    read = build_reader(registry, [], current_scope=current_scope)
    admission = Admission(store, registry, connector, read, current_scope=current_scope)

    def dispatch(route, payload):
        return admission.dispatch('POST', ROOT + route, SESSION, b'session', payload)[:2]

    def catalog(op, **args):
        return dispatch('read', {'id': 'source', 'op': 'pg.' + op, 'args': args})

    try:
        assert dispatch('connect', _credentials())[0] == 200
        status, result = catalog('tree')
        assert status == 200
        ids = {(item['schema'], item['name']): item['id']
               for schema in result['data']['schemas'] for item in schema['tables']}
        assert set(ids) == {parent, line_item}
        assert catalog('preview', object_id=ids[line_item], limit=1)[0] == 200
        assert catalog('exact_count', object_id=ids[line_item]) == (200, {'data': {'row_count': 250}})
        status, result = catalog('relationships', object_id=ids[line_item])
        assert status == 200
        assert [edge['target']['id'] for edge in result['data']['outgoing']] == [ids[parent]]
        status, result = catalog('describe', object_id=ids[line_item])
        assert status == 200
        assert 'f' not in {row['kind'] for row in result['data']['constraints']}

        scope['source'] = (line_item,)
        assert catalog('preview', object_id=ids[parent]) == (404, {'error': 'object_not_found'})
        assert catalog('relationships', object_id=ids[line_item]) == (
            200, {'data': {'incoming': [], 'outgoing': [], 'references': []}},
        )
        assert catalog('stats', object_id=ids[line_item])[0] == 200
        connector.assert_called_once()
    finally:
        admission.leases.close()
