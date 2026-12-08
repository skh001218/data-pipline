from contextlib import closing
from hashlib import sha256

import pytest

from db_explorer import source_jobs
from db_explorer.source_first_load import CollectionMode, FirstLoadResult, RelationLoad
from test_db_explorer_source_change import ACTOR, PASSWORD, USERNAME, dispatch, object_id, table, validated, wait_for_job
from test_db_explorer_stage2_load_receipt import _add, _provenance, _start, collector, source_fixture


RELATIONS = ('public.refunds', 'public.customers')


@pytest.fixture
def snapshot(collector):
    job = _start(collector, _add(table('refunds', key='id'), table('customers')))
    assert wait_for_job(collector.admin, job)['status'] == 'succeeded'
    return collector, job


def test_snapshot_reopens_with_one_full_result_in_request_order(snapshot, monkeypatch):
    collector, job = snapshot
    version = collector.store.get('shop')
    directory = collector.load_root / job
    silver = directory / 'silver.sqlite'
    original_digest = sha256(silver.read_bytes()).hexdigest()
    silver.write_bytes(b'replaced Silver')
    monkeypatch.setattr(source_jobs, 'file_digest', lambda *_: pytest.fail('snapshot lookup hashed Silver'))

    restarted = collector.make_admin()
    try:
        jobs = restarted._jobs
        assert jobs.read_job(job) == (404, {'code': 'job_missing'})
        (customer, refund), digest = jobs.read_first_load_snapshot('shop', RELATIONS[::-1])
        assert (customer.provenance, refund.provenance) == (
            _provenance(version, 'customers'), _provenance(version, 'refunds'),
        )
        assert customer.result is refund.result
        assert refund.result == FirstLoadResult(directory, (
            RelationLoad('public', 'refunds', ('id',), CollectionMode.SNAPSHOT, 'relation_1', 1, 1, 1),
            RelationLoad('public', 'customers', (), CollectionMode.SNAPSHOT, 'relation_2', 0, 0, 0),
        ))
        assert digest == original_digest
        for selection in ((), RELATIONS[:1], (RELATIONS[0],) * 2, (*RELATIONS, 'public.orders'),
                          ('public.Refunds', RELATIONS[1])):
            assert jobs.read_first_load_snapshot('shop', selection) is None
        assert jobs.read_first_load_snapshot('other', RELATIONS) is None
    finally:
        restarted.close()


def test_snapshot_requires_every_selected_table_for_initial_load(collector):
    status, probe = dispatch(collector.admin, '/probe', {'connection': {
        'name': 'Another source', 'engine': 'postgres', 'host': 'warehouse.fixture.test', 'port': 5432,
        'database': 'shop', 'username': USERNAME, 'password': PASSWORD, 'tls': 'require',
    }})
    assert status == 200, probe
    status, body = dispatch(collector.admin, '/connect', validated(collector.admin, {
        'name': 'Another source', 'probeId': probe['probeId'],
        'tables': [table(name) for name in ('orders', 'refunds', 'customers')], 'relations': [], 'terms': [],
    }))
    assert status == 202, body
    assert wait_for_job(collector.admin, body['jobId'])['status'] == 'succeeded'
    version = next(version for version in collector.store.latest() if version.source_id != 'shop')
    jobs = collector.admin._jobs
    all_relations = ('public.orders', *RELATIONS)
    assert len(jobs.read_first_load_snapshot(version.source_id, all_relations)[0]) == 3
    assert jobs.read_first_load_snapshot(version.source_id, RELATIONS) is None

    with closing(collector.store._connect()) as db, db:
        db.execute('DELETE FROM source_first_load_receipts WHERE source_id = ? AND object_id = ?',
                   (version.source_id, object_id('orders')))
    assert jobs.read_first_load_snapshot(version.source_id, all_relations) is None
    assert jobs.read_first_load_snapshot(version.source_id, RELATIONS) is None


@pytest.mark.parametrize('column,value', [
    ('job_directory', 'x' * 32),
    ('silver_sha256', '0' * 64),
    ('silver_sha256', 'invalid'),
    ('config_sha256', '0' * 64),
    ('schema_name', 'other'),
    ('key_column', 'unknown'),
    ('configured_mode', 'cdc'),
    ('target_table', 'relation_0'),
    ('source_count', 'invalid'),
    ('bronze_count', -1),
    ('silver_count', 1),
])
def test_snapshot_rejects_inconsistent_receipts(snapshot, column, value):
    collector, _ = snapshot
    if column == 'job_directory':
        (collector.load_root / value).mkdir()
    with closing(collector.store._connect()) as db, db:
        db.execute(f'UPDATE source_first_load_receipts SET {column} = ? WHERE object_id = ?',
                   (value, object_id('customers')))
    assert collector.admin._jobs.read_first_load_snapshot('shop', RELATIONS) is None


def test_snapshot_rejects_configured_cdc_with_a_verified_baseline(collector):
    job = _start(collector, _add(table('refunds', 'cdc', 'id'), table('customers')))
    assert wait_for_job(collector.admin, job)['status'] == 'succeeded'
    jobs = collector.admin._jobs
    assert jobs.read_first_load_receipt(_provenance(collector.store.get('shop'), 'refunds')) is not None
    assert jobs.read_first_load_snapshot('shop', RELATIONS) is None


@pytest.mark.parametrize('invalid_state', ['canonical_config', 'suspended', 'unverified', 'inactive', 'mixed_version'])
def test_snapshot_requires_the_current_active_verified_registration(snapshot, invalid_state):
    collector, _ = snapshot
    store = collector.store
    version = store.get('shop')
    if invalid_state == 'mixed_version':
        store.save('shop', version.config, actor=ACTOR, expected_version=version.version, load_status='active')
    with closing(store._connect()) as db, db:
        if invalid_state in ('canonical_config', 'suspended'):
            original = version.canonical_config
            config = original + b' ' if invalid_state == 'canonical_config' else original.replace(
                b'"status":"connecting"', b'"status":"suspended"',
            )
            assert config != original
            digest = version.config_sha256 if invalid_state == 'canonical_config' else sha256(config).hexdigest()
            db.execute('UPDATE source_versions SET canonical_config = ?, config_sha256 = ? WHERE version = 2',
                       (config, digest))
            db.execute('UPDATE source_first_load_receipts SET config_sha256 = ?', (digest,))
        elif invalid_state == 'unverified':
            db.execute("UPDATE source_collection_outcomes SET verified_at = NULL, failure_code = 'silver_failed'")
        elif invalid_state == 'inactive':
            db.execute("UPDATE source_loads SET status = 'failed' WHERE version = 2")
        else:
            db.execute("INSERT INTO source_collection_outcomes SELECT source_id, 3, verified_at, failure_code "
                       "FROM source_collection_outcomes WHERE version = 2")
            db.execute('UPDATE source_first_load_receipts SET version = 3 WHERE object_id = ?',
                       (object_id('customers'),))
    assert collector.admin._jobs.read_first_load_snapshot('shop', RELATIONS) is None


def test_snapshot_reads_registration_and_receipts_in_one_sqlite_transaction(snapshot, monkeypatch):
    collector, _ = snapshot
    store = collector.store
    with closing(store._connect()) as db:
        assert db.execute('PRAGMA journal_mode = WAL').fetchone() == ('wal',)
    get_version = store._get_version

    def read_then_change(connection, source_id, version):
        current = get_version(connection, source_id, version)
        with closing(store._connect()) as writer, writer:
            writer.execute('DELETE FROM source_first_load_receipts WHERE object_id = ?', (object_id('customers'),))
        return current

    jobs = collector.admin._jobs
    with monkeypatch.context() as patch:
        patch.setattr(store, '_get_version', read_then_change)
        assert jobs.read_first_load_snapshot('shop', RELATIONS) is not None
    assert jobs.read_first_load_snapshot('shop', RELATIONS) is None
