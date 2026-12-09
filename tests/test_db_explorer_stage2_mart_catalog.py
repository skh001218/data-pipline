"""Exercise both Stage 2 publication layouts in disposable PostgreSQL."""

from datetime import date, timedelta
from decimal import Decimal
import json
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
_CATEGORY_MART = "dm_daily_payment_by_product_type"
_CATEGORY_METRIC = f"{_CATEGORY_MART}.total"
_CATEGORY_SOURCE = "game_demo.purchases"
_SOURCE_STAMP = json.dumps((2, _CATEGORY_SOURCE, "/private/category-silver.db"))
_CATEGORY_STATE, _CATEGORY_VERSIONS, _CATEGORY_DAILY = (
    sql.Identifier(_SCHEMA, f"stage2_category_{suffix}") for suffix in ("state", "versions", "daily")
)
_CATEGORY_ROWS = (
    (_ROWS[1][0], "Action", Decimal("99")),
    (_DAY, "action", Decimal("2")),
    (_DAY, "Player's choice", Decimal("3.50")),
    (_DAY, "Action", Decimal("12")),
)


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


@pytest.fixture
def with_category(installed):
    store, admin, read = installed
    # Mirror the category reporter's DDL. The publisher in this checkout provisions daily totals.
    with admin.transaction():
        admin.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(_OWNER)))
        admin.execute(sql.SQL("""
            CREATE TABLE {versions} (
                version bigint PRIMARY KEY CHECK (version > 0),
                ref text NOT NULL UNIQUE,
                checksum text NOT NULL,
                idempotency_key text NOT NULL UNIQUE,
                source_stamp text NOT NULL,
                data_as_of timestamptz CHECK (pg_catalog.isfinite(data_as_of)),
                category_policy_sha256 text COLLATE pg_catalog."C"
                    CHECK (category_policy_sha256 ~ '^[0-9a-f]{{64}}$')
            );
            CREATE TABLE {daily} (
                version bigint NOT NULL REFERENCES {versions} (version),
                day date NOT NULL,
                category text COLLATE pg_catalog."C" NOT NULL CHECK (
                    char_length(category) BETWEEN 1 AND 100
                    AND category = btrim(category) AND category !~ '[[:cntrl:]]'
                ),
                total numeric NOT NULL CHECK (total > '-Infinity'::numeric AND total < 'Infinity'::numeric),
                PRIMARY KEY (version, day, category)
            );
            CREATE TABLE {state} (
                singleton boolean PRIMARY KEY DEFAULT TRUE CHECK (singleton),
                source_id text NOT NULL,
                mart_name text NOT NULL,
                metric_id text NOT NULL,
                category_column text COLLATE pg_catalog."C" NOT NULL CHECK (category_column = 'product_type'),
                committed_version bigint REFERENCES {versions} (version),
                registered_version bigint REFERENCES {versions} (version)
            );
            GRANT SELECT (singleton, source_id, mart_name, metric_id, category_column, committed_version,
                registered_version) ON {state} TO stage2_reader;
            GRANT SELECT (version, ref, checksum, source_stamp) ON {versions} TO stage2_reader;
            GRANT SELECT (version, day, category, total) ON {daily} TO stage2_reader
        """).format(state=_CATEGORY_STATE, versions=_CATEGORY_VERSIONS, daily=_CATEGORY_DAILY))
        admin.execute(sql.SQL("""
            INSERT INTO {} (source_id, mart_name, metric_id, category_column)
            VALUES (%s, %s, %s, 'product_type')
        """).format(_CATEGORY_STATE), (_SOURCE_ID, _CATEGORY_MART, _CATEGORY_METRIC))
    return store, admin, read


def _publish_category(admin, version=1, *, rows=_CATEGORY_ROWS):
    with admin.transaction(), admin.cursor() as cursor:
        cursor.execute(sql.SQL("""
            INSERT INTO {} (version, ref, checksum, idempotency_key, source_stamp, data_as_of, category_policy_sha256)
            VALUES (%s, %s, %s, %s, %s, '2026-06-15 12:00:00+00', %s)
        """).format(_CATEGORY_VERSIONS),
            (version, f"ref {version}", "a" * 64, f"private key {version}", _SOURCE_STAMP, "b" * 64))
        cursor.executemany(sql.SQL("INSERT INTO {} (version, day, category, total) VALUES (%s, %s, %s, %s)")
                           .format(_CATEGORY_DAILY), [(version, *row) for row in rows])
        cursor.execute(sql.SQL("UPDATE {} SET committed_version = %s, registered_version = %s").format(_CATEGORY_STATE),
                       (version, version))


def _category_key(catalog):
    [mart] = [mart for mart in catalog.list_marts()["marts"] if mart["mart_id"] == _CATEGORY_MART]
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


def test_category_and_legacy_coexist_with_independent_heads(with_category):
    store, admin, read = with_category
    _publish(store)
    with read() as conn:
        catalog = Stage2MartCatalog(conn)
        legacy_key = _key(catalog)
        legacy = catalog.overview(*legacy_key)["mart"]
        assert catalog.list_marts() == {"status": "ok", "marts": [legacy], "stage2_unpublished": True}

        _publish_category(admin)
        category_key = _category_key(catalog)
        assert catalog.list_marts()["stage2_unpublished"] is False
        assert catalog.overview(*legacy_key)["mart"] == legacy
        assert catalog.preview(*legacy_key)["columns"] == ["day", "total"]
        assert catalog.preview(legacy_key[0], category_key[1]) == {"status": "missing"}
        assert catalog.preview(category_key[0], legacy_key[1]) == {"status": "missing"}

        assert conn.execute("""
            SELECT pg_catalog.has_column_privilege(current_user, %s, column_name, 'SELECT')
            FROM unnest(ARRAY['idempotency_key', 'data_as_of', 'category_policy_sha256']) AS column_name
        """, (f"{_SCHEMA}.stage2_category_versions",)).fetchall() == [(False,)] * 3
        conn.rollback()
        overview = catalog.overview(*category_key)
        assert overview["mart"]["published_version"] == 1
        assert overview["row_count"] == {"status": "ok", "value": len(_CATEGORY_ROWS)}
        assert overview["mart"]["source_table"] == _CATEGORY_SOURCE
        lineage = catalog.lineage(*category_key)
        assert lineage["edges"] == [{"kind": "lineage", "from": _CATEGORY_SOURCE, "to": _CATEGORY_MART}]

        expected = [{"day": day, "product_type": category, "total": total}
                    for day, category, total in sorted(_CATEGORY_ROWS)]
        page = catalog.preview(*category_key)
        assert page["columns"] == ["day", "product_type", "total"]
        assert page["rows"] == expected
        assert "/private/" not in repr((overview, lineage, page))
        assert catalog.preview(*category_key, sort_by="product_type", descending=True)["rows"] == [
            expected[2], expected[1], expected[0], expected[3],
        ]
        assert catalog.simple_preview(*category_key, offset=1, search="ACTION")["rows"] == expected[2:]
        assert catalog.preview(*category_key, filters={"product_type": "Player's choice"})["rows"] == [expected[1]]
        assert catalog.preview(*category_key, filters={"product_type": "' OR TRUE --"})["rows"] == []
        assert catalog.simple_preview(*category_key, offset=0, search="' OR TRUE --")["rows"] == []
        for args, reason in [
            ({"sort_by": "category"}, "invalid_sort"),
            ({"filters": {"category": "Action"}}, "invalid_filter"),
            ({"filters": {"product_type": "x" * 257}}, "invalid_filter"),
            ({"search": "x" * 257}, "invalid_request"),
            ({"offset": 2**53}, "invalid_request"),
        ]:
            with pytest.raises(CatalogRequestError, match=reason):
                catalog.preview(*category_key, **args)

        masked = Stage2MartCatalog(conn, masks={(_SCHEMA, "stage2_category_daily"): {"category", "version"}})
        masked_page = masked.preview(*category_key)
        assert masked_page["masked_columns"] == ["product_type"]
        assert all(row["product_type"] is None for row in masked_page["rows"])
        assert masked.simple_preview(*category_key, offset=0, search="action")["rows"] == []
        with pytest.raises(CatalogRequestError, match="invalid_sort"):
            masked.preview(*category_key, sort_by="product_type")
        with pytest.raises(CatalogRequestError, match="invalid_filter"):
            masked.preview(*category_key, filters={"product_type": "Action"})

        replacement = [(_DAY, str(index), Decimal("8")) for index in range(MAX_ROWS + 1)]
        _publish_category(admin, 2, rows=replacement)
        assert catalog.preview(*category_key) == {"status": "missing"}
        assert _category_key(catalog) != category_key
        page = catalog.preview(*_category_key(catalog), limit=MAX_ROWS + 20)
        assert page["limit"] == len(page["rows"]) == MAX_ROWS
        assert page["has_more"]
        admin.execute(sql.SQL("UPDATE {} SET registered_version = 1").format(_CATEGORY_STATE))
        assert catalog.list_marts() == {"status": "ok", "marts": [legacy], "stage2_unpublished": True}


def test_binding_distinguishes_layouts_with_identical_mart_and_proof(with_category):
    store, admin, read = with_category
    release = _publish(store)
    _publish_category(admin)
    admin.execute(sql.SQL("UPDATE {} SET mart_name = %s").format(sql.Identifier(_SCHEMA, "stage2_state")),
                  (_CATEGORY_MART,))
    admin.execute(sql.SQL("UPDATE {} SET ref = %s, checksum = %s").format(_CATEGORY_VERSIONS),
                  (release.ref, release.checksum))
    with read() as conn:
        catalog = Stage2MartCatalog(conn)
        legacy, category = catalog.list_marts()["marts"]
        assert legacy["binding_id"] != category["binding_id"]
        for mart, columns in ((legacy, ["day", "total"]), (category, ["day", "product_type", "total"])):
            assert catalog.preview(mart["binding_id"], _CATEGORY_MART)["columns"] == columns


@pytest.mark.parametrize(("change", "identifier", "surviving"), [
    ("REVOKE SELECT (category_column) ON {} FROM stage2_reader", _CATEGORY_STATE, _TARGET.name),
    ("REVOKE SELECT (source_stamp) ON {} FROM stage2_reader", _CATEGORY_VERSIONS, _TARGET.name),
    ("REVOKE SELECT (category) ON {} FROM stage2_reader", _CATEGORY_DAILY, _TARGET.name),
    ("REVOKE SELECT (total) ON {} FROM stage2_reader", sql.Identifier(_SCHEMA, "stage2_daily"), _CATEGORY_MART),
    ("ALTER TABLE {} OWNER TO postgres", _CATEGORY_DAILY, _TARGET.name),
    ("ALTER TABLE {} ADD COLUMN extra text", _CATEGORY_STATE, _TARGET.name),
    ("ALTER TABLE {} ALTER COLUMN data_as_of TYPE timestamp", _CATEGORY_VERSIONS, _TARGET.name),
])
def test_invalid_category_or_legacy_layout_leaves_other_head_readable(with_category, change, identifier, surviving):
    store, admin, read = with_category
    _publish(store)
    _publish_category(admin)
    with read() as conn:
        catalog = Stage2MartCatalog(conn)
        before = catalog.list_marts()["marts"]
        admin.execute(sql.SQL(change).format(identifier))
        [mart] = catalog.list_marts()["marts"]
        assert mart["mart_id"] == surviving
        assert catalog.list_marts()["stage2_unpublished"] is False
        for head in before:
            expected = "ok" if head["mart_id"] == surviving else "missing"
            assert catalog.preview(head["binding_id"], head["mart_id"])["status"] == expected


@pytest.mark.parametrize(("table", "column", "value", "unpublished"), [
    (_CATEGORY_STATE, "source_id", "src_wrong", False),
    (_CATEGORY_STATE, "mart_name", "another_mart", False),
    (_CATEGORY_STATE, "metric_id", _METRIC, False),
    (_CATEGORY_STATE, "category_column", "category", False),
    (_CATEGORY_VERSIONS, "source_stamp", "not JSON", True),
    (_CATEGORY_VERSIONS, "source_stamp", json.dumps((2, "game_demo.players", "identity")), True),
    (_CATEGORY_VERSIONS, "source_stamp", json.dumps((0, _CATEGORY_SOURCE, "identity")), True),
    (_CATEGORY_VERSIONS, "source_stamp", json.dumps((2, _CATEGORY_SOURCE, "")), True),
    (_CATEGORY_VERSIONS, "checksum", "bad", True),
])
def test_category_contract_mismatch_hides_head(with_category, table, column, value, unpublished):
    store, admin, read = with_category
    _publish(store)
    _publish_category(admin)
    with read() as conn:
        catalog = Stage2MartCatalog(conn)
        key = _category_key(catalog)
        if column == "category_column":
            admin.execute(sql.SQL("ALTER TABLE {} DROP CONSTRAINT stage2_category_state_category_column_check")
                          .format(table))
        admin.execute(sql.SQL("UPDATE {} SET {} = %s").format(table, sql.Identifier(column)), (value,))
        result = catalog.list_marts()
        assert [mart["mart_id"] for mart in result["marts"]] == [_TARGET.name]
        assert result["stage2_unpublished"] is unpublished
        assert catalog.overview(*key) == {"status": "missing"}
