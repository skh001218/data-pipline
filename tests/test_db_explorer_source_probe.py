import os
from dataclasses import dataclass, field
from types import SimpleNamespace

import psycopg
import pytest
from psycopg.pq import TransactionStatus
from psycopg.rows import dict_row

from db_explorer.source_probe import (
    Column,
    ForeignKey,
    ProbeFailure,
    ReplicationCapabilities,
    SourceProbeError,
    probe_postgres,
)

MAX_LENGTH_TABLE = "a" * 63


@dataclass
class CatalogConnection:
    results: list
    statements: list = field(default_factory=list)
    info: SimpleNamespace = field(
        default_factory=lambda: SimpleNamespace(transaction_status=TransactionStatus.IDLE)
    )

    def transaction(self):
        return self

    def cursor(self, *, row_factory):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def execute(self, sql, params=None):
        self.statements.append((sql, params))
        result = self.results.pop(0)
        if isinstance(result, Exception):
            raise result
        return self

    def fetchone(self):
        return self.results.pop(0)

    def __iter__(self):
        return iter(self.results.pop(0))


def test_catalog_only_bound_arguments_and_typed_result():
    schema = "Mixed'Schema"
    table = 'x"; SELECT 1; --'
    publication = "p'ub"
    connection = CatalogConnection(
        [
            None,
            None,
            None,
            (False, True, "logical"),
            None,
            (42, True),
            None,
            [("created", "timestamp with time zone", False, True)],
            None,
            [
                ("p", "pkey", ["created"], None, None, []),
                ("u", "unique", ["created"], None, None, []),
                ("f", "parent", ["created"], "other", "parent", ["time"]),
            ],
            None,
            [(publication,)],
        ]
    )

    source = probe_postgres(connection, schema, table, publication=publication)

    assert (source.schema, source.table) == (schema, table)
    assert source.columns == (Column("created", "timestamp with time zone", False),)
    assert source.primary_key == ("created",)
    assert source.unique_keys == (("created",),)
    assert source.time_columns == ("created",)
    assert source.foreign_keys == (
        ForeignKey("parent", ("created",), "other", "parent", ("time",)),
    )
    assert source.replication == ReplicationCapabilities("logical", True, (publication,))
    assert source.replication.prerequisites_met
    assert connection.statements[0][0].endswith("READ ONLY")
    assert [params for _, params in connection.statements if params is not None] == [
        (schema, table),
        (42,),
        (42,),
        (schema, table, publication, publication),
    ]
    assert all(
        identifier not in sql
        for sql, _ in connection.statements
        for identifier in (schema, table, publication)
    )
    assert not connection.results


@pytest.mark.parametrize(
    ("results", "reason", "query_count"),
    [
        ([None, (True, False, "replica")], ProbeFailure.WRITER_ROLE, 3),
        ([None, (False, False, "replica"), None, None], ProbeFailure.TABLE_UNAVAILABLE, 4),
        (
            [None, (False, False, "replica"), None, (42, False)],
            ProbeFailure.SELECT_REQUIRED,
            4,
        ),
        ([psycopg.OperationalError("private DSN")], ProbeFailure.CATALOG_QUERY_FAILED, 3),
    ],
)
def test_typed_refusals_stop_catalog_access(results, reason, query_count):
    connection = CatalogConnection([None, None, *results])
    with pytest.raises(SourceProbeError) as error:
        probe_postgres(connection, "private schema", "private table")
    assert error.value.reason is reason
    assert str(error.value) == reason.value
    assert len(connection.statements) == query_count


def test_active_transaction_is_left_alone():
    connection = CatalogConnection([])
    connection.info.transaction_status = TransactionStatus.INTRANS
    with pytest.raises(SourceProbeError) as error:
        probe_postgres(connection, "a", "b")
    assert error.value.reason is ProbeFailure.CONNECTION_NOT_IDLE
    assert not connection.statements


def test_invalid_identifier_is_rejected_before_sql():
    connection = CatalogConnection([])
    with pytest.raises(SourceProbeError) as error:
        probe_postgres(connection, "a", "b", publication="bad\x00name")
    assert error.value.reason is ProbeFailure.INVALID_TARGET
    assert not connection.statements


@pytest.fixture(scope="module")
def postgres():
    socket = os.environ.get("DB_EXPLORER_TEST_PG_SOCKET", "")
    if not os.path.isabs(socket):
        pytest.skip("requires a disposable PostgreSQL Unix socket")

    with psycopg.connect(
        host=socket, dbname="postgres", user="postgres", autocommit=True, row_factory=dict_row
    ) as connection:
        connection.execute("""
            CREATE SCHEMA "Probe Schema";
            CREATE SCHEMA "Parent Schema";
            CREATE DOMAIN "Probe Schema".event_time AS timestamptz NOT NULL;
            CREATE TABLE "Parent Schema".parent (
                first_id int, second_id int, PRIMARY KEY (first_id, second_id)
            );
            CREATE TABLE "Probe Schema"."Events" (
                a int, b int, payload text, recorded "Probe Schema".event_time,
                PRIMARY KEY (b, a),
                UNIQUE (payload, a),
                CONSTRAINT parent_link FOREIGN KEY (a, b)
                    REFERENCES "Parent Schema".parent (first_id, second_id)
            );
            CREATE TABLE "Probe Schema".unpublished (id int);
            CREATE TABLE "Probe Schema".unreadable (id int);
            CREATE ROLE probe_reader;
            CREATE ROLE probe_replicator REPLICATION;
            CREATE ROLE probe_writer_group;
            CREATE ROLE probe_inherited_writer;
            CREATE ROLE probe_column_writer;
            CREATE ROLE probe_owner_group;
            CREATE ROLE probe_inherited_owner;
            CREATE ROLE probe_inherits_replication;
            CREATE ROLE probe_no_schema;
            GRANT probe_reader TO probe_replicator, probe_inherited_writer,
                                  probe_column_writer, probe_inherited_owner,
                                  probe_inherits_replication;
            GRANT probe_writer_group TO probe_inherited_writer;
            GRANT probe_owner_group TO probe_inherited_owner;
            GRANT probe_replicator TO probe_inherits_replication;
            GRANT USAGE ON SCHEMA "Probe Schema" TO probe_reader;
            GRANT SELECT ON "Probe Schema"."Events", "Probe Schema".unpublished
                TO probe_reader, probe_no_schema;
            GRANT DELETE ON "Probe Schema".unpublished TO probe_writer_group;
            GRANT UPDATE (id) ON "Probe Schema".unpublished TO probe_column_writer;
            ALTER TABLE "Probe Schema".unpublished OWNER TO probe_owner_group;
            REVOKE ALL ON "Probe Schema".unpublished FROM probe_owner_group;
            CREATE PUBLICATION probe_pub FOR TABLE "Probe Schema"."Events";
        """)
        long_table = psycopg.sql.Identifier("Probe Schema", MAX_LENGTH_TABLE)
        connection.execute(psycopg.sql.SQL("CREATE TABLE {} (id int)").format(long_table))
        connection.execute(psycopg.sql.SQL("GRANT SELECT ON {} TO probe_reader").format(long_table))
        yield connection


def test_admin_probe_uses_only_pinned_transport_and_session(postgres, caplog, tmp_path):
    from types import SimpleNamespace
    from time import monotonic, sleep
    from db_explorer.source_admin import SourceAdmin
    from db_explorer.source_store import SourceStore
    from db_explorer.targets import TargetRegistry

    connections = TargetRegistry([dict(id='fixture', name='fixture', engine='postgresql', tab='operational',
                                       host='source.fixture.test', port=5432, database='postgres', tls='disable')])
    calls = []
    def dial(target, username, password):
        assert target.id == 'fixture' and password == 'fixture-password'
        calls.append(username)
        connection = psycopg.connect(host=postgres.info.host, dbname='postgres', user='postgres', autocommit=True)
        connection.execute(psycopg.sql.SQL('SET ROLE {}').format(psycopg.sql.Identifier(username)))
        return SimpleNamespace(connection=connection, close=connection.close)

    now = [10.0]
    api = SourceAdmin(connections, dial, clock=lambda: now[0])
    route = '/api/admin/sources/'
    config = dict(engine='postgres', host='source.fixture.test', port=5432, database='postgres',
                  username='probe_replicator', password='fixture-password', tls='disable')
    result = api('POST', route + 'probe', 'admin@fixture.test', 'own-token',
                 {'connection': {**config, 'host': 'wrong.fixture.test'}})
    assert result == (422, {'error': 'unregistered_target'}) and calls == []
    result = api('POST', route + 'probe', 'admin@fixture.test', 'own-token',
                 {'connection': {**config, 'username': 'probe_inherited_writer'}})
    assert result == (422, {'error': 'writer_role'})
    status, probe = api('POST', route + 'probe', 'admin@fixture.test', 'own-token', {'connection': config})
    assert status == 200 and probe['replication'] is True
    assert probe['walLevel'] == postgres.execute('SHOW wal_level').fetchone()['wal_level']
    payload = {'probeId': probe['probeId']}
    assert api('POST', route + 'discover', 'admin@fixture.test', 'another-token', payload)[0] == 404
    status, listing = api('POST', route + 'discover', 'admin@fixture.test', 'own-token', payload)
    assert status == 200
    item = next(obj for obj in listing['objects'] if obj['name'] == 'Events')
    status, shape = api('POST', route + 'inspect', 'admin@fixture.test', 'own-token', {**payload, 'objectIds': [item['id']]})
    assert status == 200 and shape['objects'][0]['primaryKey'] == ('b', 'a')
    assert 'fixture-password' not in repr((probe, listing, shape)) + caplog.text
    now[0] += 301
    api.reap()
    assert api('POST', route + 'discover', 'admin@fixture.test', 'own-token', payload)[0] == 404

    postgres.execute('INSERT INTO "Probe Schema".unpublished VALUES (41), (42)')
    version_store = SourceStore(tmp_path / 'versions.sqlite3', tmp_path / 'credential.key')
    app = SourceAdmin(connections, dial, store=version_store, load_root=tmp_path)
    def call(action, value, token='own-token'):
        return app('POST', route + action, 'admin@fixture.test', token, value)

    try:
        status, probe = call('probe', {'connection': config})
        assert status == 200, probe
        _, listing = call('discover', {'probeId': probe['probeId']})
        obj = next(item for item in listing['objects'] if item['name'] == 'unpublished')
        draft = {'name': '격리 원천', 'probeId': probe['probeId'], 'relations': [], 'terms': [],
                 'tables': [{'objectId': obj['id'], 'mode': 'snapshot', 'keyColumn': None, 'timeColumn': None}]}
        status, checked = call('validate', draft)
        assert status == 200, checked
        submission = {**draft, **checked}
        assert call('connect', submission, 'another-token')[0] == 409
        assert call('connect', {**submission, 'name': '변조'})[0] == 409
        status, accepted = call('connect', submission)
        assert status == 202, accepted
        assert call('connect', submission) == (202, accepted)
        until = monotonic() + 12
        job = {}
        while monotonic() < until:
            _, job = app('GET', route + 'job/' + accepted['jobId'], 'admin@fixture.test', 'own-token', None)
            if job['status'] in ('succeeded', 'failed'):
                break
            sleep(.02)
        assert job['status'] == 'succeeded', job
        original_count = postgres.execute('SELECT count(*) AS n FROM "Probe Schema".unpublished').fetchone()['n']
        assert job['counts'] == [{'schema': 'Probe Schema', 'table': 'unpublished', 'source': original_count,
                                  'bronze': original_count, 'silver': original_count}]
        source, = version_store.latest()
        assert version_store.load_state(source.source_id, 1) == 'active'
        for file in tmp_path.rglob('*'):
            if file.is_file():
                assert b'fixture-password' not in file.read_bytes(), file.name
    finally:
        app.close()


@pytest.mark.parametrize("autocommit", [True, False])
def test_postgres_metadata_and_real_replication_facts(postgres, autocommit):
    wal_level = postgres.execute("SHOW wal_level").fetchone()["wal_level"]
    postgres.execute("SET ROLE probe_replicator")
    postgres.autocommit = autocommit
    try:
        source = probe_postgres(postgres, "Probe Schema", "Events", publication="probe_pub")
        absent = probe_postgres(postgres, "Probe Schema", "Events", publication="missing")
        unpublished = probe_postgres(postgres, "Probe Schema", "unpublished")
    finally:
        postgres.autocommit = True
        postgres.execute("RESET ROLE")

    assert (source.schema, source.table) == ("Probe Schema", "Events")
    assert [(column.name, column.nullable) for column in source.columns] == [
        ("a", False),
        ("b", False),
        ("payload", True),
        ("recorded", False),
    ]
    assert source.columns[-1].data_type == '"Probe Schema".event_time'
    assert source.primary_key == ("b", "a")
    assert source.unique_keys == (("payload", "a"),)
    assert source.time_columns == ("recorded",)
    assert source.foreign_keys == (
        ForeignKey(
            "parent_link", ("a", "b"), "Parent Schema", "parent", ("first_id", "second_id")
        ),
    )
    assert source.replication == ReplicationCapabilities(wal_level, True, ("probe_pub",))
    assert source.replication.prerequisites_met == (wal_level == "logical")
    assert absent.replication == unpublished.replication == ReplicationCapabilities(
        wal_level, True, ()
    )


@pytest.mark.parametrize(
    ("role", "table", "reason"),
    [
        ("postgres", "Events", ProbeFailure.WRITER_ROLE),
        ("probe_inherited_writer", "Events", ProbeFailure.WRITER_ROLE),
        ("probe_column_writer", "Events", ProbeFailure.WRITER_ROLE),
        ("probe_inherited_owner", "Events", ProbeFailure.WRITER_ROLE),
        ("probe_reader", "unreadable", ProbeFailure.SELECT_REQUIRED),
        ("probe_no_schema", "Events", ProbeFailure.SELECT_REQUIRED),
        ("probe_reader", 'Events"; SELECT 1; --', ProbeFailure.TABLE_UNAVAILABLE),
        ("probe_reader", MAX_LENGTH_TABLE + "suffix", ProbeFailure.TABLE_UNAVAILABLE),
    ],
)
def test_postgres_refuses_writers_and_inaccessible_targets(postgres, role, table, reason):
    postgres.execute(psycopg.sql.SQL("SET ROLE {}").format(psycopg.sql.Identifier(role)))
    try:
        with pytest.raises(SourceProbeError) as error:
            probe_postgres(postgres, "Probe Schema", table)
        assert error.value.reason is reason
        assert postgres.info.transaction_status == TransactionStatus.IDLE
    finally:
        postgres.execute("RESET ROLE")


def test_postgres_replication_attribute_is_not_inherited(postgres):
    postgres.execute("SET ROLE probe_inherits_replication")
    try:
        source = probe_postgres(postgres, "Probe Schema", "Events")
    finally:
        postgres.execute("RESET ROLE")
    assert source.replication.publications == ("probe_pub",)
    assert not source.replication.role_has_replication
    assert not source.replication.prerequisites_met


def test_postgres_catalog_lookup_ignores_temporary_shadow(postgres):
    postgres.execute("CREATE TEMP TABLE pg_class (unexpected_column int)")
    postgres.execute("SET ROLE probe_reader")
    search_path = postgres.execute("SHOW search_path").fetchone()
    try:
        source = probe_postgres(postgres, "Probe Schema", MAX_LENGTH_TABLE)
        assert source.columns == (Column("id", "integer", True),)
        assert postgres.execute("SHOW search_path").fetchone() == search_path
    finally:
        postgres.execute("RESET ROLE")
        postgres.execute("DROP TABLE pg_temp.pg_class")
