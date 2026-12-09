"""Exercise the Stage 2 catalog against the real publisher in disposable PostgreSQL."""

from datetime import date, timedelta
from decimal import Decimal
import re

import psycopg
from psycopg import sql
import pytest

from db_explorer.pg_catalog import CatalogRequestError, DEFAULT_ROWS, MAX_ROWS
from db_explorer.stage2_mart_catalog import Stage2MartCatalog
from nl_mart.local_publication import MartTarget
from nl_mart.stage2_gold_store import create_stage2_gold_store, provision_stage2_gold_store
from nl_mart.stage2_publication_binding import PublicationEnrollment, PublicationSource
from test_stage2_gold_store import postgres  # noqa: F401


_SOURCE_ID = "src_0123456789abcdef01234567"
_SCHEMA = f"gold_{_SOURCE_ID}"
_OWNER = f"{_SCHEMA}_owner"
_DIRECT_SOURCE = "sales.order_items"
_TARGET = MartTarget(_SOURCE_ID, "O'Reilly daily sales")
_METRIC = "order_item.daily_total"
_DAY = date(2026, 6, 15)
_ROWS = ((_DAY, Decimal("100.00")), (_DAY + timedelta(days=1), Decimal("20.125")))
_EMPTY = {"status": "ok", "marts": [], "stage2_unpublished": False}
_UNPUBLISHED = {**_EMPTY, "stage2_unpublished": True}


@pytest.fixture
def installed(postgres, request):
    admin, params = postgres
    schema, owner = sql.Identifier(_SCHEMA), sql.Identifier(_OWNER)
    admin.execute(sql.SQL("CREATE ROLE {} LOGIN").format(owner))
    admin.execute(sql.SQL("CREATE SCHEMA {} AUTHORIZATION {}").format(schema, owner))
    enrollment = PublicationEnrollment(PublicationSource(_SOURCE_ID, 2, _DIRECT_SOURCE, "/private/silver.db"), _SCHEMA)
    publisher = lambda: psycopg.connect(**params, user=_OWNER)
    read = lambda **kwargs: psycopg.connect(**params, user="stage2_reader", **kwargs)
    measure_names = getattr(request, "param", ())
    try:
        provision_stage2_gold_store(
            enrollment, target=_TARGET, metric_id=_METRIC, connect=publisher, measure_names=measure_names,
        )
        daily_value = sql.Identifier("counts" if measure_names else "total")
        admin.execute(sql.SQL("""
            GRANT USAGE ON SCHEMA {schema} TO stage2_reader;
            GRANT SELECT (singleton, source_id, mart_name, metric_id, committed_version, registered_version)
                ON {state} TO stage2_reader;
            GRANT SELECT (version, ref, checksum, source_stamp) ON {versions} TO stage2_reader;
            GRANT SELECT (version, day, {daily_value}) ON {daily} TO stage2_reader
        """).format(schema=schema, state=sql.Identifier(_SCHEMA, "stage2_state"),
                    versions=sql.Identifier(_SCHEMA, "stage2_versions"),
                    daily=sql.Identifier(_SCHEMA, "stage2_daily"), daily_value=daily_value))
        if measure_names:
            admin.execute(sql.SQL("GRANT SELECT (measure_names) ON {} TO stage2_reader")
                          .format(sql.Identifier(_SCHEMA, "stage2_state")))
        store = create_stage2_gold_store(
            enrollment, target=_TARGET, metric_id=_METRIC, connect_read=publisher, connect_write=publisher,
            measure_names=measure_names,
        )
        yield store, admin, read
    finally:
        admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))
        admin.execute(sql.SQL("DROP ROLE {}").format(owner))


def _publish(store, *, key="review 1", rows=_ROWS):
    return store.publish_and_register(_TARGET, rows, idempotency_key=key, before_commit=lambda: True)


def _key(catalog):
    [mart] = catalog.list_marts()["marts"]
    return mart["binding_id"], mart["mart_id"]


def test_publisher_lifecycle_and_read_shapes(installed):
    store, _, read = installed
    with read() as conn:
        catalog = Stage2MartCatalog(conn)
        assert catalog.list_marts() == _UNPUBLISHED
        release = store.publish(_TARGET, _ROWS, idempotency_key="review 1", before_commit=lambda: True)
        assert catalog.list_marts() == _UNPUBLISHED
        store.register(_TARGET, release, before_commit=lambda: True)

        binding, mart_id = _key(catalog)
        assert re.fullmatch(r"stage2:[0-9a-f]{64}", binding)
        assert mart_id == _TARGET.name
        assert catalog.list_marts()["stage2_unpublished"] is False
        overview = catalog.overview(binding, mart_id)
        assert overview["row_count"] == {"status": "ok", "value": 2}
        assert overview["mart"]["published_version"] == 1
        assert overview["mart"]["source_table"] == _DIRECT_SOURCE
        assert catalog.preview(binding, mart_id, sort_by="total", limit=1) == {
            "status": "ok", "columns": ["day", "total"], "masked_columns": [],
            "rows": [{"day": _ROWS[1][0], "total": _ROWS[1][1]}],
            "limit": 1, "has_more": True, "limit_reached": True,
        }
        page = catalog.simple_preview(binding, mart_id, offset=1, search="2026-06")
        assert page["rows"] == [{"day": _ROWS[1][0], "total": _ROWS[1][1]}]
        assert page["limit"] == DEFAULT_ROWS
        assert page["offset"] == 1 and page["estimated_rows"] is None
        assert page["publication"] == dict.fromkeys(("generation", "published_at", "quality_passed", "quality_ref"))
        lineage = catalog.lineage(binding, mart_id)
        assert lineage["nodes"] == [{"kind": "source_table", "name": _DIRECT_SOURCE},
                                    {"kind": "mart", "name": mart_id}]
        assert lineage["edges"] == [{"kind": "lineage", "from": _DIRECT_SOURCE, "to": mart_id}]
        assert catalog.build_sql(binding, mart_id) == {"status": "missing", "reason": "execution_receipt_missing"}
        assert catalog.structure(binding, mart_id) == {"status": "unsupported"}
        assert "/private/" not in repr((overview, lineage, page))
        assert catalog.preview(binding, "other' --") == {"status": "missing"}
        assert catalog.preview(f"stage2:{_SCHEMA}", mart_id) == {"status": "missing"}
        store.publish(_TARGET, _ROWS, idempotency_key="review 2", before_commit=lambda: True)
        assert catalog.list_marts() == _UNPUBLISHED
        assert catalog.preview(binding, mart_id) == {"status": "missing"}


def test_preview_masks_filters_and_row_cap(installed):
    store, _, read = installed
    _publish(store, rows=[(_DAY + timedelta(days=i), Decimal("100.00") + i) for i in range(MAX_ROWS + 1)])
    with read() as conn:
        catalog = Stage2MartCatalog(conn)
        key = _key(catalog)
        oversized_page = MAX_ROWS + 20
        page = catalog.preview(*key, limit=oversized_page)
        assert page["limit"] == MAX_ROWS and len(page["rows"]) == MAX_ROWS and page["has_more"]
        assert catalog.preview(*key, filters={"total": "100.00"})["rows"] == [
            {"day": _DAY, "total": Decimal("100.00")},
        ]
        assert catalog.preview(*key, filters={"total": "100.00' OR TRUE --"})["rows"] == []

        masked = Stage2MartCatalog(conn, masks={(_SCHEMA, "stage2_daily"): {"total", "version"}})
        page = masked.preview(*key, limit=1)
        assert page["rows"] == [{"day": _DAY, "total": None}] and page["masked_columns"] == ["total"]
        assert masked.simple_preview(*key, offset=0, search="100.00")["rows"] == []
        with pytest.raises(CatalogRequestError, match="invalid_sort"):
            masked.preview(*key, sort_by="total")
        with pytest.raises(CatalogRequestError, match="invalid_filter"):
            masked.preview(*key, filters={"total": "100.00"})


@pytest.mark.parametrize("bad_stamp", ["not JSON", '{"version": 2}', '[0, "sales.order_items", "identity"]',
                                       '[2, "/private/silver.db", "identity"]'])
def test_invalid_source_stamp_supplies_no_lineage(installed, bad_stamp):
    store, admin, read = installed
    _publish(store)
    admin.execute(sql.SQL("UPDATE {} SET source_stamp = %s").format(sql.Identifier(_SCHEMA, "stage2_versions")),
                  (bad_stamp,))
    with read() as conn:
        catalog = Stage2MartCatalog(conn)
        key = _key(catalog)
        assert catalog.overview(*key)["mart"]["source_table"] is None
        lineage = catalog.lineage(*key)
        assert lineage["status"] == "missing" and lineage["nodes"] == [] and lineage["edges"] == []


@pytest.mark.parametrize(("table", "change", "expected"), [
    ("stage2_state", "UPDATE {} SET source_id = 'src_1234'", _EMPTY),
    ("stage2_state", "UPDATE {} SET registered_version = NULL", _UNPUBLISHED),
    ("stage2_versions", "UPDATE {} SET checksum = 'bad'", _UNPUBLISHED),
    ("stage2_versions", "UPDATE {} SET ref = ''", _UNPUBLISHED),
    ("stage2_versions", "DELETE FROM {}", _UNPUBLISHED),
    ("stage2_state", "REVOKE SELECT (metric_id) ON {} FROM stage2_reader", _EMPTY),
    ("stage2_versions", "REVOKE SELECT (source_stamp) ON {} FROM stage2_reader", _EMPTY),
    ("stage2_daily", "REVOKE SELECT (total) ON {} FROM stage2_reader", _EMPTY),
    (None, "REVOKE USAGE ON SCHEMA {} FROM stage2_reader", _EMPTY),
    (None, "ALTER SCHEMA {} OWNER TO postgres", _EMPTY),
    ("stage2_daily", "ALTER TABLE {} OWNER TO postgres", _EMPTY),
    ("stage2_daily", "ALTER TABLE {} ADD COLUMN extra text", _EMPTY),
    ("stage2_daily", "ALTER TABLE {} ALTER COLUMN total TYPE integer", _EMPTY),
    ("stage2_daily", "ALTER TABLE {} ENABLE ROW LEVEL SECURITY", _EMPTY),
])
def test_invalid_or_unauthorized_store_is_hidden(installed, table, change, expected):
    store, admin, read = installed
    _publish(store)
    with read() as conn:
        catalog = Stage2MartCatalog(conn)
        key = _key(catalog)
        with admin.transaction():
            # Model a missing proof despite the publisher's protective foreign keys.
            if change.startswith("DELETE"):
                admin.execute("SET LOCAL session_replication_role TO replica")
            identifier = sql.Identifier(_SCHEMA, table) if table is not None else sql.Identifier(_SCHEMA)
            admin.execute(sql.SQL(change).format(identifier))
        assert catalog.list_marts() == expected
        assert catalog.preview(*key) == {"status": "missing"}


def test_owner_matched_view_cannot_replace_daily_table(installed):
    store, admin, read = installed
    _publish(store)
    with read() as conn:
        catalog = Stage2MartCatalog(conn)
        key = _key(catalog)
        admin.execute(sql.SQL("""
            ALTER TABLE {daily} RENAME TO daily_data;
            CREATE VIEW {daily} AS SELECT version, day, total FROM {data};
            ALTER VIEW {daily} OWNER TO {owner};
            GRANT SELECT ON {daily} TO stage2_reader
        """).format(daily=sql.Identifier(_SCHEMA, "stage2_daily"), data=sql.Identifier(_SCHEMA, "daily_data"),
                    owner=sql.Identifier(_OWNER)))
        assert catalog.list_marts() == _EMPTY
        assert catalog.preview(*key) == {"status": "missing"}


@pytest.mark.parametrize("installed", [("orders",)], indirect=True)
def test_count_contract_is_excluded(installed):
    store, _, read = installed
    _publish(store, rows=[(_DAY.isoformat(), {"orders": 7})])
    with read() as conn:
        assert Stage2MartCatalog(conn).list_marts() == _EMPTY


def test_page_and_head_share_one_read_only_snapshot(installed):
    store, _, read = installed
    _publish(store)
    replacement = ((_DAY, Decimal("999")),)
    observed = []

    class AdvancingCursor(psycopg.Cursor):
        def execute(self, query, params=None, **kwargs):
            statement = query.as_string(self) if isinstance(query, sql.Composable) else query
            if not observed and statement.startswith('SELECT "day", "total" FROM ONLY'):
                observed.append(super().execute("""
                    SELECT current_setting('transaction_isolation') AS isolation,
                           current_setting('transaction_read_only') AS read_only
                """).fetchone())
                _publish(store, key="review 2", rows=replacement)
            return super().execute(query, params, **kwargs)

    with read(cursor_factory=AdvancingCursor) as conn:
        catalog = Stage2MartCatalog(conn)
        old_key = _key(catalog)
        assert catalog.preview(*old_key)["rows"] == [{"day": day, "total": total} for day, total in _ROWS]
        assert observed == [{"isolation": "repeatable read", "read_only": "on"}]
        assert catalog.preview(*old_key) == {"status": "missing"}
        current_key = _key(catalog)
        assert current_key != old_key
        assert catalog.preview(*current_key)["rows"] == [{"day": _DAY, "total": Decimal("999")}]


@pytest.mark.parametrize(("column", "replacement"), [("ref", "new ref"), ("checksum", "0" * 64)])
def test_binding_changes_with_exact_proof(installed, column, replacement):
    store, admin, read = installed
    _publish(store)
    with read() as conn:
        catalog = Stage2MartCatalog(conn)
        old_key = _key(catalog)
        admin.execute(sql.SQL("UPDATE {} SET {} = %s").format(sql.Identifier(_SCHEMA, "stage2_versions"),
                                                              sql.Identifier(column)), (replacement,))
        assert _key(catalog) != old_key
        assert catalog.overview(*old_key) == {"status": "missing"}
