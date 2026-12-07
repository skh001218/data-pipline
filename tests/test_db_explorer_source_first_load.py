import json
import os
import sqlite3
from types import SimpleNamespace

import psycopg
import pytest
from psycopg.pq import TransactionStatus
from psycopg.rows import dict_row

from db_explorer import source_first_load as worker
from db_explorer.source_first_load import (
    CollectionMode,
    FirstLoadError,
    LoadProgress,
    SelectedRelation,
    run_first_load,
)
from db_explorer.source_probe import Column, PostgresSource, ReplicationCapabilities, probe_postgres


@pytest.fixture(scope="module")
def postgres():
    socket = os.environ.get("DB_EXPLORER_TEST_PG_SOCKET", "")
    if not os.path.isabs(socket):
        pytest.skip("requires a disposable PostgreSQL Unix socket")

    with psycopg.connect(host=socket, dbname="postgres", user="postgres", autocommit=True) as admin:
        assert admin.execute("SELECT inet_server_addr(), current_setting('listen_addresses')").fetchone() == (
            None, "",
        )
        admin.execute("""
            CREATE ROLE first_load_reader LOGIN REPLICATION;
            ALTER ROLE first_load_reader SET default_transaction_read_only = on;
            CREATE SCHEMA "First load";
            CREATE TABLE "First load"."Orders""." (
                "tenant key" int, id int, total numeric, payload json,
                created_at timestamptz, PRIMARY KEY ("tenant key", id)
            );
            CREATE TABLE "First load".events (id integer PRIMARY KEY, body text);
            CREATE TABLE "First load".empty (note text);
            CREATE TABLE "First load".bad_keys (id integer);
            CREATE TABLE "First load".big_row (id integer PRIMARY KEY, body text);
            CREATE TABLE "First load".replaced (id integer PRIMARY KEY);
            INSERT INTO "First load"."Orders""." VALUES (
                1, 101, 1234567890123456789.000000000000000001,
                '{"a": 1, "a": 2}', '2026-10-01 08:00:00+09'
            ), (2, 101, NULL, NULL, NULL);
            INSERT INTO "First load".events VALUES (1, 'initial');
            INSERT INTO "First load".bad_keys VALUES (1), (1), (NULL);
            INSERT INTO "First load".big_row VALUES (1, repeat('x', 1024 * 1024));
            GRANT USAGE ON SCHEMA "First load" TO first_load_reader;
            GRANT SELECT ON ALL TABLES IN SCHEMA "First load" TO first_load_reader;
            CREATE PUBLICATION first_load_pub FOR TABLE "First load"."Orders"".";
        """)
        yield admin, socket


@pytest.fixture
def connection(postgres):
    _, socket = postgres
    with psycopg.connect(
        host=socket, dbname="postgres", user="first_load_reader", row_factory=dict_row,
    ) as reader:
        yield reader


def selection(connection, table, mode=CollectionMode.SNAPSHOT, key=None):
    relation = probe_postgres(connection, "First load", table)
    return SelectedRelation(relation, relation.primary_key if key is None else key, mode)


def bronze(directory, table):
    from pyiceberg.catalog.sql import SqlCatalog
    from sqlalchemy.engine import URL

    with SqlCatalog(
        "source_first_load", uri=URL.create("sqlite", database=str(directory / "catalog.sqlite")),
        **{"py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO"},
    ) as catalog:
        target = catalog.load_table(("bronze", table))
        return target.current_snapshot(), target.scan().to_arrow().to_pylist()


def test_actual_snapshot_iceberg_silver_and_nondestructive_edit(postgres, connection, tmp_path):
    pytest.importorskip("pyiceberg.catalog.sql")
    admin, _ = postgres
    orders = selection(connection, 'Orders".', CollectionMode.CDC)
    events = selection(connection, "events", CollectionMode.INCREMENTAL)
    empty = selection(connection, "empty")
    assert orders.inspected.replication.prerequisites_met
    expected_counts = [
        admin.execute(f'SELECT count(*) FROM "First load".{name}').fetchone()[0]
        for name in ('"Orders""."', "events", "empty")
    ]
    progress = []

    def record(event):
        progress.append(event)
        if event == LoadProgress("source_read", 1, 3):
            state = connection.execute("""
                SELECT current_setting('transaction_isolation') AS isolation,
                       current_setting('transaction_read_only') AS read_only,
                       current_user AS role
            """).fetchone()
            assert state == {
                "isolation": "repeatable read", "read_only": "on", "role": "first_load_reader",
            }
            # Commit after the first relation was read, before the second relation's count.
            admin.execute("""INSERT INTO "First load".events VALUES (2, 'after snapshot')""")

    directory = tmp_path / "first attempt"
    try:
        result = run_first_load(
            connection, (orders, events, empty), directory, max_rows=3, progress=record,
        )
        assert result.status == "loaded"
        assert result.baseline_mode == CollectionMode.SNAPSHOT
        assert [item.configured_mode for item in result.relations] == [
            CollectionMode.CDC, CollectionMode.INCREMENTAL, CollectionMode.SNAPSHOT,
        ]
        assert [item.key for item in result.relations] == [("tenant key", "id"), ("id",), ()]
        assert progress == [
            LoadProgress(phase, index, 3)
            for phase in ("source_read", "bronze_verified", "silver_verified")
            for index in (1, 2, 3)
        ]
        assert connection.info.transaction_status is TransactionStatus.IDLE
        assert admin.execute('SELECT count(*) FROM "First load".events').fetchone() == (2,)
        assert admin.execute("SELECT count(*) FROM pg_replication_slots").fetchone() == (0,)

        with sqlite3.connect(directory / "silver.sqlite") as silver:
            for item, expected in zip(result.relations, expected_counts, strict=True):
                snapshot, stored = bronze(directory, item.target_table)
                assert bool(snapshot) == bool(expected)
                direct_silver = silver.execute(f"SELECT count(*) FROM {item.target_table}").fetchone()[0]
                assert item.source_count == item.bronze_count == item.silver_count == expected
                assert len(stored) == direct_silver == expected

            payloads = silver.execute("SELECT source_key, payload FROM relation_1").fetchall()
            orders_by_tenant = {json.loads(key)["tenant key"]: payload for key, payload in payloads}
            assert "1234567890123456789.000000000000000001" in orders_by_tenant[1]
            assert '"a": 1, "a": 2' in orders_by_tenant[1]
            assert json.loads(orders_by_tenant[1])["created_at"] == "2026-09-30T23:00:00+00:00"
            assert json.loads(orders_by_tenant[2])["total"] is None

        with pytest.raises(FirstLoadError, match="^target_directory_failed$"):
            run_first_load(connection, (events,), directory)
        edited = run_first_load(connection, (events,), tmp_path / "edited")
        assert len(edited.relations) == 1
        assert edited.relations[0].silver_count == 2
        assert len(bronze(directory, "relation_1")[1]) == 2
        assert len(bronze(directory, "relation_2")[1]) == 1
        with sqlite3.connect(directory / "silver.sqlite") as previous:
            assert previous.execute("SELECT count(*) FROM relation_1").fetchone() == (2,)
            assert previous.execute("SELECT count(*) FROM relation_2").fetchone() == (1,)
    finally:
        admin.execute('DELETE FROM "First load".events WHERE id = 2')


@pytest.mark.parametrize(
    ("tables", "max_rows", "error"),
    [
        ((('Orders".', None), ("events", None)), 2, "row_limit_exceeded"),
        ((("bad_keys", ("id",)),), 10, "invalid_source_key"),
        ((("big_row", None),), 10, "byte_limit_exceeded"),
    ],
)
def test_snapshot_failure_does_not_create_targets(connection, tmp_path, tables, max_rows, error):
    selected = tuple(selection(connection, table, key=key) for table, key in tables)
    directory = tmp_path / "failed"
    with pytest.raises(FirstLoadError, match=f"^{error}$"):
        run_first_load(connection, selected, directory, max_rows=max_rows)
    assert connection.info.transaction_status is TransactionStatus.IDLE
    assert not directory.exists()


def test_active_transaction_left_alone(connection, tmp_path):
    source = selection(connection, "events")
    with connection.transaction():
        with pytest.raises(FirstLoadError, match="^connection_not_idle$"):
            run_first_load(connection, (source,), tmp_path / "failed")
        assert connection.info.transaction_status is TransactionStatus.INTRANS
        assert connection.execute("SELECT 1 AS available").fetchone() == {"available": 1}


def test_replacement_view_is_refused_after_inspection(postgres, connection, tmp_path):
    admin, _ = postgres
    selected = selection(connection, "replaced")
    admin.execute("""
        ALTER TABLE "First load".replaced RENAME TO original;
        CREATE VIEW "First load".replaced AS SELECT 1 AS id;
        GRANT SELECT ON "First load".replaced TO first_load_reader;
    """)
    directory = tmp_path / "failed"
    with pytest.raises(FirstLoadError, match="^source_relation_changed_or_nonlocal$"):
        run_first_load(connection, (selected,), directory)
    assert connection.info.transaction_status is TransactionStatus.IDLE
    assert not directory.exists()


def test_progress_failure_is_sanitized(connection, tmp_path, caplog):
    source = selection(connection, "events")
    secret = "password=first-load-test-secret"

    def failing_progress(_):
        raise RuntimeError(secret)

    directory = tmp_path / "failed"
    with pytest.raises(FirstLoadError, match="^progress_failed$") as error:
        run_first_load(connection, (source,), directory, progress=failing_progress)
    assert error.value.__context__ is None
    assert secret not in caplog.text
    assert connection.info.transaction_status is TransactionStatus.IDLE
    assert not directory.exists()


def test_bronze_count_mismatch_fails_before_silver(connection, tmp_path, monkeypatch):
    pytest.importorskip("pyiceberg.catalog.sql")
    from pyiceberg.table import Table

    monkeypatch.setattr(Table, "append", lambda *args, **kwargs: None)
    directory = tmp_path / "failed"
    progress = []
    with pytest.raises(FirstLoadError, match="^bronze_count_mismatch$"):
        run_first_load(
            connection, (selection(connection, "events"),), directory, progress=progress.append,
        )
    assert progress == [LoadProgress("source_read", 1, 1)]
    assert not (directory / "silver.sqlite").exists()


def test_silver_count_mismatch_fails_after_commit(connection, tmp_path, monkeypatch):
    pytest.importorskip("pyiceberg.catalog.sql")
    connect = sqlite3.connect
    directory = tmp_path / "failed"

    def connect_with_missing_silver_row(database, *args, **kwargs):
        if database == (directory / "silver.sqlite").as_uri() + "?mode=ro":
            with connect(directory / "silver.sqlite") as writer:
                writer.execute("DELETE FROM relation_1")
        return connect(database, *args, **kwargs)

    monkeypatch.setattr(worker.sqlite3, "connect", connect_with_missing_silver_row)
    progress = []
    with pytest.raises(FirstLoadError, match="^silver_count_mismatch$"):
        run_first_load(
            connection, (selection(connection, "events"),), directory, progress=progress.append,
        )
    assert progress == [LoadProgress("source_read", 1, 1), LoadProgress("bronze_verified", 1, 1)]
    assert len(bronze(directory, "relation_1")[1]) == 1


@pytest.mark.parametrize("max_rows", [0, True, 10_001])
def test_invalid_budget_needs_no_database(max_rows, tmp_path):
    source = PostgresSource(
        "public", "events", (Column("id", "integer", False),), ("id",), (), (), (),
        ReplicationCapabilities("replica", False, ()),
    )
    with pytest.raises(FirstLoadError, match="^invalid_limits_or_selection$"):
        run_first_load(
            None, (SelectedRelation(source, ("id",), CollectionMode.SNAPSHOT),),
            tmp_path / "failed", max_rows=max_rows,
        )


def test_driver_diagnostics_are_not_exposed(tmp_path, caplog):
    source = PostgresSource(
        "public", "events", (Column("id", "integer", False),), ("id",), (), (), (),
        ReplicationCapabilities("replica", False, ()),
    )
    secret = "password=private-driver-diagnostic"

    def failed_transaction():
        raise psycopg.OperationalError(secret)

    connection = SimpleNamespace(
        info=SimpleNamespace(transaction_status=TransactionStatus.IDLE),
        transaction=failed_transaction,
    )
    with pytest.raises(FirstLoadError, match="^source_read_failed$") as error:
        run_first_load(
            connection, (SelectedRelation(source, ("id",), CollectionMode.SNAPSHOT),),
            tmp_path / "failed",
        )
    assert error.value.__context__ is None
    assert secret not in caplog.text
