from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from hashlib import sha256
import json
from threading import Barrier, Event
from time import monotonic, sleep
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest

from db_explorer import source_admin, source_jobs
from db_explorer.http_auth import AuthAPI
from db_explorer.source_first_load import FirstLoadError, LoadProgress, RelationLoad
from db_explorer.source_probe import Column, PostgresSource, ReplicationCapabilities
from db_explorer.source_store import SourceStore
from db_explorer.targets import TargetRegistry


ROOT = '/api/admin/sources'
ACTOR = 'admin@fixture.test'
TOKEN, OTHER_TOKEN, CSRF = 'a' * 32, 'b' * 32, 'c' * 32
PASSWORD = 'private-fixture-password'
USERNAME = 'private-fixture-role'


def object_id(name):
    return sha256(json.dumps(['public', name]).encode()).hexdigest()[:32]


def table(name, mode='snapshot', key=None, time=None):
    return {'objectId': object_id(name), 'mode': mode, 'keyColumn': key, 'timeColumn': time}


def change(action, version, **fields):
    return {'sourceId': 'shop', 'baseVersion': version, 'action': action, **fields}


def dispatch(admin, route, payload=None, token=TOKEN):
    auth = Mock()
    auth.session.return_value = {'email': ACTOR, 'role': 'admin'}
    status, body, _ = AuthAPI(auth, source_admin=admin).dispatch(
        'GET' if payload is None else 'POST', ROOT + route, payload,
        {'Cookie': f'__Host-explorer-session={token}; __Host-explorer-csrf={CSRF}',
         'X-CSRF-Token': CSRF, 'Idempotency-Key': (payload or {}).get('validationId', 'fixture')},
        '127.0.0.1',
    )
    return status, body


def validated(admin, payload, token=TOKEN):
    status, result = dispatch(admin, '/validate', payload, token)
    assert status == 200, result
    return {**payload, **result}


def wait_for_job(admin, job_id):
    deadline = monotonic() + 5
    while monotonic() < deadline:
        status, job = dispatch(admin, '/job/' + job_id)
        assert status == 200
        if job['status'] in ('succeeded', 'failed'):
            return job
        sleep(0.005)
    pytest.fail('source job did not finish')


def submit(admin, payload, route='/change'):
    status, receipt = dispatch(admin, route, validated(admin, payload))
    assert status == 202, receipt
    return wait_for_job(admin, receipt['jobId'])


@pytest.fixture
def fixture(tmp_path, monkeypatch):
    store = SourceStore(tmp_path / 'sources.sqlite3', tmp_path / 'sources.key')
    registry = TargetRegistry([{
        'id': 'warehouse', 'name': 'Warehouse', 'engine': 'postgresql', 'tab': 'operational',
        'host': 'warehouse.fixture.test', 'port': 5432, 'database': 'shop', 'tls': 'verify-full',
    }])
    columns = (Column('id', 'integer', False), Column('updated_at', 'timestamp', False))
    state = SimpleNamespace(now=0, cdc=True, catalog=['orders', 'refunds', 'customers'],
                            columns={name: columns for name in ('orders', 'refunds', 'customers')})
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.execute.return_value.fetchone.side_effect = lambda: (False, state.cdc, 'logical')
    cursor.execute.return_value.fetchall.side_effect = lambda: [
        ('public', name, 2, True) for name in state.catalog
    ]
    connector = Mock(side_effect=lambda *args: SimpleNamespace(connection=connection, close=Mock()))

    def inspect(_, schema, name):
        return PostgresSource(schema, name, state.columns[name], ('id',), (), ('updated_at',), (),
                              ReplicationCapabilities('logical', state.cdc, ('publication',)))

    inspection = Mock(side_effect=inspect)
    monkeypatch.setattr(source_admin, 'probe_postgres', inspection)
    monkeypatch.setattr(source_jobs, 'probe_postgres', inspection)
    load_root = tmp_path / 'loads'
    load_root.mkdir()

    def load(conn, selections, path, *, progress):
        assert conn is connection
        progress(LoadProgress('bronze_verified', len(selections), len(selections)))
        path.mkdir()
        (path / 'bronze').write_text('baseline')
        return SimpleNamespace(relations=[
            RelationLoad(row.inspected.schema, row.inspected.table, row.key, row.mode,
                         f'relation_{index}', 2, 2, 2)
            for index, row in enumerate(selections)
        ])

    loader = Mock(side_effect=load)
    monkeypatch.setattr(source_jobs, 'run_first_load', loader)
    store.save('shop', {
        'source_id': 'shop', 'name': 'Shop', 'action': 'connect', 'status': 'connecting',
        'username': USERNAME, 'target_id': 'warehouse', 'cdcCapability': 'supported',
        'tables': [{**table('orders'), 'schema': 'public', 'name': 'orders', 'columns': [
            {'name': c.name, 'type': c.data_type, 'nullable': c.nullable} for c in columns
        ]}],
        'relations': [],
        'terms': [{'objectId': object_id('orders'), 'column': None, 'term': 'Order', 'definition': 'A sale.'}],
    }, actor=ACTOR, expected_version=0, collection_credential=PASSWORD, load_status='active')
    previous = load_root / 'previous'
    previous.mkdir()
    (previous / 'silver').write_text('retained')

    def make_admin():
        return source_admin.SourceAdmin(registry, connector, store=store, load_root=load_root,
                                        clock=lambda: state.now)

    with_admin = make_admin()
    try:
        yield SimpleNamespace(admin=with_admin, make_admin=make_admin, store=store,
                              connector=connector, inspection=inspection, loader=loader, state=state,
                              load_root=load_root)
    finally:
        with_admin.close()


def test_all_changes_use_retained_context_and_preserve_history_and_data(fixture):
    admin, store = fixture.admin, fixture.store
    context = {'sourceId': 'shop', 'baseVersion': 1}
    status, discovered = dispatch(admin, '/discover', context)
    assert status == 200
    assert {row['name'] for row in discovered['objects']} == {'orders', 'refunds', 'customers'}
    status, inspected = dispatch(admin, '/inspect', {**context, 'objectIds': [object_id('refunds')]})
    assert status == 200 and inspected['objects'][0]['columns'][0]['name'] == 'id'
    added = change(
        'add', 1, tables=[table('refunds'), table('customers')],
        relations=[{'fromObjectId': object_id('refunds'), 'fromColumn': 'id',
                    'toObjectId': object_id('customers'), 'toColumn': 'id', 'definition': 'Refund owner'}],
        terms=[{'objectId': object_id('refunds'), 'column': 'id', 'term': 'Refund', 'definition': 'A return.'}],
    )
    before = fixture.inspection.call_count
    request = validated(admin, added)
    assert fixture.inspection.call_count == before + 2
    assert dispatch(admin, '/change', request, OTHER_TOKEN)[0] == 409
    assert dispatch(admin, '/connect', request)[0] == 409
    assert dispatch(admin, '/change', {**request, 'baseVersion': 2})[0] == 409
    status, receipt = dispatch(admin, '/change', request)
    assert status == 202
    job = wait_for_job(admin, receipt['jobId'])
    assert job == {'status': 'succeeded', 'percent': 100, 'counts': [
        {'schema': 'public', 'table': name, 'source': 2, 'bronze': 2, 'silver': 2}
        for name in ('refunds', 'customers')
    ]}
    fixture.state.now = 181
    assert dispatch(admin, '/change', request) == (202, receipt)
    assert fixture.loader.call_count == 1
    assert dispatch(admin, '/discover', context)[0] == 409
    assert dispatch(admin, '/inspect', {**context, 'objectIds': [object_id('orders')]})[0] == 409

    assert submit(admin, change('remove', 2, objectIds=[object_id('refunds')]))['status'] == 'succeeded'
    assert store.get('shop', 3).config['relations'] == []
    assert [row['term'] for row in store.get('shop', 3).config['terms']] == ['Order']
    assert store.get('shop', 2).config['relations'][0]['definition'] == 'Refund owner'
    assert len(store.get('shop', 2).config['terms']) == 2
    fixture.state.columns['orders'] += (Column('extra', 'text', True),)
    assert submit(admin, change('change_mode', 3, table=table('orders', 'incremental', 'id', 'updated_at')))[
        'status'] == 'succeeded'
    assert store.get('shop', 4).config['tables'][0]['columns'][-1]['name'] == 'extra'
    assert submit(admin, change('suspend', 4))['status'] == 'succeeded'
    assert dispatch(admin, '')[1]['sources'][0]['status'] == 'suspended'
    assert submit(admin, change('resume', 5))['status'] == 'succeeded'
    listing = dispatch(admin, '')[1]
    history = dispatch(admin, '/history/shop')[1]
    assert listing['sources'][0]['status'] == 'active'
    assert listing['sources'][0]['latestVersion'] == 6
    assert [(row['version'], row['action']) for row in history['versions']] == list(enumerate(
        ['connect', 'add', 'remove', 'change_mode', 'suspend', 'resume'], 1
    ))
    assert all(row['actor'] == ACTOR and row['createdAt'] for row in history['versions'])
    assert PASSWORD not in repr((discovered, inspected, job, listing, history))
    assert USERNAME not in repr((discovered, inspected, job, listing, history))
    assert {store.get_collection_credential('shop', i) for i in range(1, 7)} == {PASSWORD}
    assert all(call.args[0].id == 'warehouse' and call.args[1:] == (USERNAME, PASSWORD)
               for call in fixture.connector.call_args_list)
    assert fixture.loader.call_count == 1
    assert (fixture.load_root / 'previous' / 'silver').read_text() == 'retained'
    assert (fixture.load_root / receipt['jobId'] / 'bronze').read_text() == 'baseline'


def test_invalid_changes_use_current_permissions_and_columns(fixture):
    admin = fixture.admin
    payload = change('change_mode', 1, table=table('orders', 'cdc', 'id'))
    assert dispatch(admin, '/inspect', {'sourceId': 'shop', 'baseVersion': 1, 'objectIds': [object_id('orders')]})[0] == 200
    fixture.state.cdc = False
    assert dispatch(admin, '/validate', payload) == (422, {'code': 'cdc_unavailable'})
    fixture.state.columns['orders'] = (Column('id', 'integer', False),)
    assert dispatch(admin, '/validate', change('change_mode', 1, table=table(
        'orders', 'incremental', 'id', 'updated_at',
    ))) == (422, {'code': 'invalid_columns'})
    assert dispatch(admin, '/validate', change('remove', 1, objectIds=[object_id('refunds')]))[0] == 422
    assert dispatch(admin, '/validate', change('change_mode', 1, table=table('orders')))[0] == 422
    assert dispatch(admin, '/validate', change('resume', 1))[0] == 422
    assert dispatch(admin, '/validate', change('suspend', True))[0] == 400
    assert dispatch(admin, '/validate', change('suspend', 1, probeId='forged'))[0] == 400
    assert dispatch(admin, '/validate', change('suspend', 1) | {'sourceId': 'missing'})[0] == 404
    fixture.state.catalog.remove('refunds')
    assert dispatch(admin, '/validate', change('add', 1, tables=[table('refunds')], relations=[], terms=[]))[0] == 422
    expired = validated(admin, change('suspend', 1))
    fixture.state.now = 181
    assert dispatch(admin, '/change', expired)[0] == 409
    assert fixture.store.get('shop').version == 1


def test_deferred_add_runs_baseline_on_resume_and_reports_worker_failure(fixture):
    admin, store = fixture.admin, fixture.store
    assert submit(admin, change('suspend', 1))['status'] == 'succeeded'
    add = change('add', 2, tables=[table('refunds')], relations=[], terms=[])
    assert submit(admin, add)['status'] == 'succeeded'
    assert dispatch(admin, '')[1]['sources'][0]['status'] == 'suspended'
    fixture.loader.assert_not_called()
    fixture.loader.side_effect = FirstLoadError('bronze_failed')
    assert submit(admin, change('resume', 3)) == {'status': 'failed', 'percent': 0, 'code': 'bronze_failed'}
    assert store.load_state('shop', 4) == 'failed'
    source = dispatch(admin, '')[1]['sources'][0]
    assert source['status'] == 'failed'
    assert source['collectionFailureCode'] == 'bronze_failed'
    assert source['lastVerifiedCollectionAt'] is None
    assert store.get('shop', 3).config['status'] == 'suspended'
    selections = fixture.loader.call_args.args[1]
    assert [row.inspected.table for row in selections] == ['refunds']
    assert submit(admin, change('remove', 4, objectIds=[object_id('orders'), object_id('refunds')]))['status'] == 'succeeded'
    assert dispatch(admin, '')[1]['sources'][0]['tables'] == []
    assert (fixture.load_root / 'previous' / 'silver').is_file()


def test_collection_status_survives_job_expiry_restart_and_config_changes(fixture):
    admin = fixture.admin

    def source(handler=admin):
        status, listing = dispatch(handler, '')
        assert status == 200
        result = listing['sources'][0]
        assert result['ongoingCollectionLagSeconds'] is None
        return result

    assert source()['lastVerifiedCollectionAt'] is None  # Old active load has no verification record.
    assert source()['collectionFailureCode'] is None
    add = change('add', 1, tables=[table('refunds', 'cdc', 'id')], relations=[], terms=[])
    status, receipt = dispatch(admin, '/change', validated(admin, add))
    assert status == 202
    assert wait_for_job(admin, receipt['jobId'])['status'] == 'succeeded'
    first_verified = source()['lastVerifiedCollectionAt']
    assert datetime.fromisoformat(first_verified).utcoffset() == timedelta(0)

    assert submit(admin, change('change_mode', 2, table=table('orders', 'incremental', 'id', 'updated_at')))[
        'status'] == 'succeeded'
    fixture.loader.assert_called_once()
    assert source()['lastVerifiedCollectionAt'] == first_verified

    original_loader = fixture.loader.side_effect
    fixture.loader.side_effect = FirstLoadError(f'private driver details: {USERNAME}/{PASSWORD}')
    fixture.state.now = 3601
    assert submit(admin, change('add', 3, tables=[table('customers')], relations=[], terms=[])) == {
        'status': 'failed', 'percent': 0, 'code': 'first_load_failed',
    }
    assert dispatch(admin, '/job/' + receipt['jobId']) == (404, {'code': 'job_missing'})
    assert source()['lastVerifiedCollectionAt'] == first_verified
    assert source()['collectionFailureCode'] == 'first_load_failed'

    restarted = fixture.make_admin()
    try:
        assert source(restarted) == source()
        assert PASSWORD not in repr(source(restarted))
        assert USERNAME not in repr(source(restarted))
        assert submit(restarted, change('suspend', 4))['status'] == 'succeeded'
        assert source(restarted)['collectionFailureCode'] == 'first_load_failed'
        assert source(restarted)['lastVerifiedCollectionAt'] == first_verified
        fixture.loader.side_effect = original_loader
        assert submit(restarted, change('resume', 5))['status'] == 'succeeded'
        assert source(restarted)['collectionFailureCode'] is None
        assert source(restarted)['lastVerifiedCollectionAt'] >= first_verified
    finally:
        restarted.close()


def test_competing_changes_check_base_version_in_sqlite(fixture, monkeypatch):
    barrier = Barrier(2)
    save = fixture.store.save

    def concurrent_save(*args, **kwargs):
        barrier.wait(timeout=5)
        return save(*args, **kwargs)

    monkeypatch.setattr(fixture.store, 'save', concurrent_save)
    other = fixture.make_admin()
    try:
        first = validated(fixture.admin, change('suspend', 1))
        second = validated(other, change('remove', 1, objectIds=[object_id('orders')]))
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(dispatch, admin, '/change', request)
                       for admin, request in ((fixture.admin, first), (other, second))]
            results = [future.result(timeout=10) for future in futures]
        assert sorted(status for status, _ in results) == [202, 409]
        assert (409, {'code': 'version_conflict'}) in results
        assert [row.version for row in fixture.store.history('shop')] == [1, 2]
        assert fixture.store.get_collection_credential('shop', 2) == PASSWORD
    finally:
        other.close()


def test_job_reports_progress_and_serializes_pending_source_changes(fixture):
    reached, release = Event(), Event()
    load = fixture.loader.side_effect

    def paused(conn, selections, path, *, progress):
        progress(LoadProgress('bronze_verified', 1, 1))
        reached.set()
        assert release.wait(5)
        return load(conn, selections, path, progress=progress)

    fixture.loader.side_effect = paused
    request = change('add', 1, tables=[table('refunds')], relations=[], terms=[])
    status, receipt = dispatch(fixture.admin, '/change', validated(fixture.admin, request))
    assert status == 202
    try:
        assert reached.wait(5)
        assert dispatch(fixture.admin, '/job/' + receipt['jobId']) == (200, {'status': 'running', 'percent': 70})
        assert dispatch(fixture.admin, '')[1]['sources'][0]['lastVerifiedCollectionAt'] is None
        suspend = validated(fixture.admin, change('suspend', 2))
        assert dispatch(fixture.admin, '/change', suspend) == (409, {'code': 'source_busy'})
    finally:
        release.set()
    assert wait_for_job(fixture.admin, receipt['jobId'])['status'] == 'succeeded'
    assert dispatch(fixture.admin, '/change', suspend)[0] == 202


def test_connect_still_creates_and_replays_a_baseline_job(fixture):
    admin = fixture.admin
    status, probe = dispatch(admin, '/probe', {'connection': {
        'name': 'Another source', 'engine': 'postgres', 'host': 'warehouse.fixture.test',
        'port': 5432, 'database': 'shop', 'username': USERNAME, 'password': PASSWORD, 'tls': 'require',
    }})
    assert status == 200
    request = validated(admin, {
        'name': 'Another source', 'probeId': probe['probeId'], 'tables': [table('orders', 'cdc', 'id')],
        'relations': [], 'terms': [],
    })
    assert dispatch(admin, '/change', request)[0] == 409
    status, receipt = dispatch(admin, '/connect', request)
    assert status == 202
    assert wait_for_job(admin, receipt['jobId'])['status'] == 'succeeded'
    assert dispatch(admin, '/discover', {'probeId': probe['probeId']})[0] == 404
    fixture.state.now = 301
    assert dispatch(admin, '/connect', request) == (202, receipt)
    created = next(version for version in fixture.store.latest() if version.source_id != 'shop')
    assert created.config['action'] == 'connect'
    assert created.config['tables'][0]['mode'] == 'cdc'
    assert fixture.store.load_state(created.source_id, 1) == 'active'
    assert fixture.loader.call_count == 1
