from contextlib import closing
from dataclasses import replace
from hashlib import sha256
import json

import pytest
from psycopg.pq import TransactionStatus

from db_explorer import source_first_load, source_jobs
from db_explorer.source_first_load import CollectionMode, FirstLoadError, RelationLoad
from db_explorer.stage2_source import SourceProvenance, resolve_stage2_source
from test_db_explorer_source_change import (
    ACTOR, change, dispatch, fixture as source_fixture, object_id, table, validated, wait_for_job,
)


@pytest.fixture
def collector(source_fixture, monkeypatch):
    source_fixture.connector.side_effect().connection.info.transaction_status = TransactionStatus.IDLE

    def snapshot(_, selections, max_rows, report):
        snapshots = []
        for selection in selections:
            rows = [(1, '[1]', '{"id":1}')] if selection.inspected.table == 'refunds' else []
            snapshots.append(source_first_load._SourceRows(len(rows), rows, 0))
        return snapshots

    def bronze(directory, snapshots, report):
        (directory / 'catalog.sqlite').touch()
        (directory / 'warehouse').mkdir()
        return [source.rows for source in snapshots]

    monkeypatch.setattr(source_first_load, '_snapshot', snapshot)
    monkeypatch.setattr(source_first_load, '_write_bronze', bronze)
    source_fixture.loader.side_effect = source_first_load.run_first_load
    return source_fixture


def _start(fixture, request):
    status, body = dispatch(fixture.admin, '/change', validated(fixture.admin, request))
    assert status == 202, body
    return body['jobId']


def _add(*tables, terms=()):
    return change('add', 1, tables=list(tables), relations=[], terms=list(terms))


def _provenance(version, name):
    return SourceProvenance(version.source_id, version.version, version.config_sha256,
                            object_id(name), f'public.{name}')


def _receipt_count(store):
    with closing(store._connect()) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name = 'source_first_load_receipts'").fetchone():
            return 0
        return db.execute('SELECT count(*) FROM source_first_load_receipts').fetchone()[0]


def test_receipt_reopens_for_one_relation_and_preserves_original_silver_digest(collector, monkeypatch):
    job = _start(collector, _add(table('refunds', 'cdc', 'id'), table('customers'), terms=[
        {'objectId': object_id('refunds'), 'column': None, 'term': '환불', 'definition': 'Returned order'},
    ]))
    admin, store = collector.admin, collector.store
    counts = [{'schema': 'public', 'table': name, 'source': count, 'bronze': count, 'silver': count}
              for name, count in (('refunds', 1), ('customers', 0))]
    assert wait_for_job(admin, job) == {'status': 'succeeded', 'percent': 100, 'counts': counts}
    assert store.load_state('shop', 2) == 'active'
    assert _receipt_count(store) == 2
    version = store.get('shop')
    assert version.config_sha256 == sha256(version.canonical_config).hexdigest()
    assert '환불'.encode() in version.canonical_config

    directory = collector.load_root / job
    silver = directory / 'silver.sqlite'
    original_digest = sha256(silver.read_bytes()).hexdigest()
    with closing(store._connect()) as db:
        assert db.execute('SELECT DISTINCT job_directory, silver_sha256 FROM source_first_load_receipts').fetchall() == [
            (job, original_digest),
        ]
    status_json = json.dumps([dispatch(admin, route)[1] for route in ('', '/history/shop', '/job/' + job)])
    assert all(value not in status_json for value in (str(directory), original_digest, 'silver.sqlite', 'relation_1'))

    # The receipt keeps the original digest even after the underlying bytes change.
    silver.write_bytes(b'replaced Silver')
    monkeypatch.setattr(source_jobs, 'file_digest', lambda *_: pytest.fail('receipt lookup hashed Silver'))
    with_admin = collector.make_admin()
    try:
        jobs = with_admin._jobs
        assert jobs.read_job(job) == (404, {'code': 'job_missing'})
        provenance = _provenance(version, 'refunds')
        evidence, digest = jobs.read_first_load_receipt(provenance)
        assert digest == original_digest
        assert evidence.provenance == provenance
        assert evidence.result.directory == directory
        assert evidence.result.relations == (
            RelationLoad('public', 'refunds', ('id',), CollectionMode.CDC, 'relation_1', 1, 1, 1),
        )
        customer, digest = jobs.read_first_load_receipt(_provenance(version, 'customers'))
        assert digest == original_digest
        assert customer.result.relations == (
            RelationLoad('public', 'customers', (), CollectionMode.SNAPSHOT, 'relation_2', 0, 0, 0),
        )
        resolved = resolve_stage2_source(store, source_id='shop', relation='public.refunds',
                                         load_root=collector.load_root, first_load=jobs.read_first_load_evidence)
        assert resolved.provenance == provenance
        assert resolved.artifacts.silver_table == 'relation_1'

        for other in (
            _provenance(version, 'orders'), replace(provenance, relation='public.Refunds'),
            replace(provenance, object_id=object_id('customers')), replace(provenance, version=1),
            replace(provenance, config_sha256='0' * 64),
        ):
            assert jobs.read_first_load_receipt(other) is None

        metadata_job = _start(collector, change('remove', 2, objectIds=[object_id('orders')]))
        assert wait_for_job(admin, metadata_job)['status'] == 'succeeded'
        assert store.load_state('shop', 3) == 'active'
        assert jobs.read_first_load_receipt(provenance) is None
        assert jobs.read_first_load_receipt(_provenance(store.get('shop'), 'refunds')) is None
        assert _receipt_count(store) == 2
    finally:
        with_admin.close()


def test_stale_completion_creates_no_receipt(collector):
    store = collector.store
    load = collector.loader.side_effect

    def superseded(*args, **kwargs):
        result = load(*args, **kwargs)
        version = store.get('shop')
        store.save('shop', {**version.config, 'status': 'suspended'}, actor=ACTOR, expected_version=2)
        return result

    collector.loader.side_effect = superseded
    job = _start(collector, _add(table('refunds')))
    assert wait_for_job(collector.admin, job)['status'] == 'succeeded'
    assert (collector.load_root / job / 'silver.sqlite').is_file()
    assert store.get('shop').version == 3
    assert _receipt_count(store) == 0
    assert collector.admin._jobs.read_first_load_receipt(_provenance(store.get('shop', 2), 'refunds')) is None


def test_failed_collection_with_artifacts_creates_no_receipt(collector):
    load = collector.loader.side_effect

    def fail(*args, **kwargs):
        load(*args, **kwargs)
        raise FirstLoadError('silver_rows_mismatch')

    collector.loader.side_effect = fail
    job = _start(collector, _add(table('refunds')))
    assert wait_for_job(collector.admin, job)['code'] == 'silver_rows_mismatch'
    assert (collector.load_root / job / 'silver.sqlite').is_file()
    assert collector.store.load_state('shop', 2) == 'failed'
    assert _receipt_count(collector.store) == 0


@pytest.mark.parametrize('bad_artifact', ['outside_result', 'symlinked_silver'])
def test_collector_rejects_untrusted_artifact_locations(collector, bad_artifact):
    load = collector.loader.side_effect

    def wrong_location(*args, **kwargs):
        result = load(*args, **kwargs)
        if bad_artifact == 'outside_result':
            outside = collector.load_root.parent / result.directory.name
            outside.mkdir()
            return replace(result, directory=outside)
        silver = result.directory / 'silver.sqlite'
        moved = silver.rename(collector.load_root.parent / 'silver.sqlite')
        silver.symlink_to(moved)
        return result

    collector.loader.side_effect = wrong_location
    job = _start(collector, _add(table('refunds')))
    assert wait_for_job(collector.admin, job)['code'] == 'first_load_failed'
    assert collector.store.load_state('shop', 2) == 'failed'
    assert _receipt_count(collector.store) == 0


def test_receipt_insert_failure_rolls_back_active_state_and_all_receipt_rows(collector):
    with closing(collector.store._connect()) as db, db:
        db.execute(source_jobs._COLLECTION_OUTCOMES)
        db.execute(source_jobs._FIRST_LOAD_RECEIPTS)
        db.execute("""CREATE TRIGGER reject_second_receipt BEFORE INSERT ON source_first_load_receipts
                      WHEN NEW.target_table = 'relation_2'
                      BEGIN SELECT RAISE(ABORT, 'fixture receipt write failure'); END""")
    job = _start(collector, _add(table('refunds'), table('customers')))
    assert wait_for_job(collector.admin, job)['code'] == 'first_load_failed'
    assert collector.store.load_state('shop', 2) == 'failed'
    assert _receipt_count(collector.store) == 0
    version = collector.store.get('shop')
    assert source_jobs.read_collection_status(collector.store, version) == ('failed', {
        'lastVerifiedCollectionAt': None, 'collectionFailureCode': 'first_load_failed',
        'ongoingCollectionLagSeconds': None,
    })


@pytest.mark.parametrize('column,value', [
    ('job_directory', '../outside'), ('job_directory', '/outside'), ('job_directory', 'x' * 32),
    ('silver_sha256', 'invalid'), ('config_sha256', '0' * 64), ('relation_name', 'orders'),
    ('key_column', 'unknown'), ('configured_mode', 'incremental'), ('target_table', 'relation_0'),
    ('source_count', 'invalid'), ('silver_count', -1), ('silver_count', 2),
])
def test_malformed_receipt_is_rejected(collector, column, value):
    job = _start(collector, _add(table('refunds')))
    assert wait_for_job(collector.admin, job)['status'] == 'succeeded'
    with closing(collector.store._connect()) as db, db:
        db.execute(f'UPDATE source_first_load_receipts SET {column} = ?', (value,))
    assert collector.admin._jobs.read_first_load_receipt(_provenance(collector.store.get('shop'), 'refunds')) is None


def test_symlinked_job_directory_is_rejected(collector):
    job = _start(collector, _add(table('refunds')))
    assert wait_for_job(collector.admin, job)['status'] == 'succeeded'
    directory = collector.load_root / job
    moved = directory.rename(collector.load_root.parent / 'outside')
    directory.symlink_to(moved, target_is_directory=True)
    assert collector.admin._jobs.read_first_load_receipt(_provenance(collector.store.get('shop'), 'refunds')) is None
