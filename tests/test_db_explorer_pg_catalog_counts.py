"""Exact-count and preview load checks against disposable PostgreSQL."""

from time import monotonic

import psycopg
import pytest

from db_explorer.pg_catalog import CatalogRequestError, exact_count, preview, stats
from db_explorer.postgres import PostgresConnectionError, _STARTUP_OPTIONS
from test_db_explorer_pg_catalog import _id, server


_LOAD_TABLE = '"Ops Space"."Load""Table"'
_LOAD_ROWS = 120_001
_SETUP_LOAD = f"""
CREATE TABLE {_LOAD_TABLE} (id integer PRIMARY KEY, payload text, secret text);
INSERT INTO {_LOAD_TABLE}
    SELECT i, 'row-' || i, 'masked-' || i FROM generate_series(1, {_LOAD_ROWS - 1}) AS i;
ANALYZE {_LOAD_TABLE};
INSERT INTO {_LOAD_TABLE} VALUES ({_LOAD_ROWS}, 'last row', 'masked-last');
CREATE TABLE "Ops Space".load_child () INHERITS ({_LOAD_TABLE});
INSERT INTO "Ops Space".load_child VALUES (0, 'child row', 'masked-child');
CREATE FOREIGN DATA WRAPPER catalog_count_fdw;
CREATE SERVER catalog_count_foreign FOREIGN DATA WRAPPER catalog_count_fdw;
CREATE FOREIGN TABLE "Ops Space".foreign_rows (id integer) SERVER catalog_count_foreign;
GRANT SELECT ON {_LOAD_TABLE}, "Ops Space".load_child, "Ops Space".foreign_rows TO catalog_reader;
"""


@pytest.fixture(scope="module")
def load_server(server):
    admin, _ = server
    admin.execute(_SETUP_LOAD)
    return server


@pytest.fixture
def reader(load_server):
    _, params = load_server
    with psycopg.connect(**params, user="catalog_reader", options=_STARTUP_OPTIONS,
                         autocommit=True) as connection:
        connection.read_only = True
        assert connection.execute("SHOW transaction_read_only").fetchone() == ("on",)
        assert connection.execute("SHOW statement_timeout").fetchone() == ("10s",)
        yield connection


def test_estimate_first_and_exact_count_and_preview_match_direct_load_oracles(reader):
    load = _id(reader, "Ops Space", "tables", 'Load"Table')
    estimate = stats(reader, load)
    assert estimate["estimated_rows"] == _LOAD_ROWS - 1

    start = monotonic()
    counted = exact_count(reader, load)
    count_seconds = monotonic() - start

    start = monotonic()
    sample = preview(reader, load, masked_columns=["secret"], limit=201, sort_by="id")
    preview_seconds = monotonic() - start

    oracle_count = reader.execute(f"SELECT count(*) FROM ONLY {_LOAD_TABLE}").fetchone()[0]
    including_children = reader.execute(f"SELECT count(*) FROM {_LOAD_TABLE}").fetchone()[0]
    oracle_rows = reader.execute(f"""
        SELECT id, payload FROM ONLY {_LOAD_TABLE} ORDER BY id LIMIT 200
    """).fetchall()
    assert counted == {"row_count": oracle_count} == {"row_count": _LOAD_ROWS}
    assert including_children == oracle_count + 1
    assert sample == {
        "columns": ["id", "payload", "secret"],
        "masked_columns": ["secret"],
        "rows": [{"id": row_id, "payload": payload, "secret": None} for row_id, payload in oracle_rows],
        "limit": 200,
        "has_more": True,
        "limit_reached": True,
    }
    assert len(oracle_rows) == 200
    print(f"{oracle_count:,} rows: exact count {count_seconds:.3f}s, preview {preview_seconds:.3f}s")
    assert count_seconds < 10
    assert preview_seconds < 10


@pytest.mark.parametrize(("schema", "group", "name"), [
    ("Other", "views", "Plain View"),
    ("Other", "views", "Unsafe View"),
    ("Other", "views", "snapshot"),
    ("Other", "functions", "fail_if_run"),
    ("Other", "procedures", "p"),
    ("Other", "tables", "policy_rows"),
    ("Other", "tables", "parted"),
    ("Ops Space", "tables", "foreign_rows"),
    ("Ops Space", None, None),
])
def test_exact_count_rejects_unsupported_objects(reader, schema, group, name):
    object_id = _id(reader, schema, group, name)
    with pytest.raises(CatalogRequestError, match="^exact_count_unavailable$"):
        exact_count(reader, object_id)


def test_exact_count_requires_a_visible_object_and_select_permission(reader):
    oid = reader.execute("SELECT 'pg_catalog.pg_class'::regclass::oid").fetchone()[0]
    with pytest.raises(CatalogRequestError, match="^invalid_object_id$"):
        exact_count(reader, "table:1; SELECT 1")
    with pytest.raises(CatalogRequestError, match="^object_not_found$"):
        exact_count(reader, f"table:{oid}")
    restricted = _id(reader, "Other", "tables", "restricted")
    with pytest.raises(PostgresConnectionError, match="^permission_denied$") as denied:
        exact_count(reader, restricted)
    assert denied.value.__context__ is None
    assert exact_count(reader, _id(reader, "Other", "tables", "unstatted")) == {"row_count": 0}


def test_contended_exact_count_times_out_and_connection_recovers(reader, load_server):
    admin, _ = load_server
    load = _id(reader, "Ops Space", "tables", 'Load"Table')
    with admin.transaction():
        admin.execute(f"LOCK TABLE ONLY {_LOAD_TABLE} IN ACCESS EXCLUSIVE MODE")
        start = monotonic()
        with pytest.raises(PostgresConnectionError, match="^timeout$") as timeout:
            exact_count(reader, load)
        elapsed = monotonic() - start
    assert timeout.value.__context__ is None
    print(f"Contended exact count returned timeout after {elapsed:.3f}s")
    assert 9 <= elapsed < 12
    assert exact_count(reader, load) == {"row_count": _LOAD_ROWS}
