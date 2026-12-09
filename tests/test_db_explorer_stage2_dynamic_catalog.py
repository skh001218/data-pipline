"""Exercise the dynamic registry's read contract in disposable PostgreSQL."""

from datetime import date, datetime, timezone
from decimal import Decimal
import json
from types import SimpleNamespace

import psycopg
from psycopg import sql
import pytest

from db_explorer.bootstrap import _json_value
from db_explorer.catalog_read import build_reader
from db_explorer.pg_catalog import CatalogRequestError
from db_explorer.stage2_mart_catalog import Stage2MartCatalog
from db_explorer.targets import TargetRegistry
from nl_mart.local_publication import MartTarget
from nl_mart.stage2_dynamic_gold import create_stage2_dynamic_gold_store, provision_stage2_mart_registry
from nl_mart.stage2_publication_binding import PublicationEnrollment, PublicationSource
from test_db_explorer_stage2_mart_catalog import _publish as publish_legacy
from test_db_explorer_stage2_mart_catalog import installed  # noqa: F401
from test_stage2_gold_store import postgres  # noqa: F401


_SOURCE_ID = "src_0123456789abcdef01234567"
_SCHEMA = f"gold_{_SOURCE_ID}"
_OWNER = f"{_SCHEMA}_owner"
_REGISTRY = sql.Identifier(_SCHEMA, "stage2_mart_registry")
_DAY = date(2026, 6, 15)
_PUBLISHED = datetime(2026, 6, 16, tzinfo=timezone.utc)
_STAMP = json.dumps([2, "sales.order_items", "/private/silver.db"])
_TOTAL = {"time": "day", "category": None, "measures": ["total"]}
_CATEGORY = {"time": "day", "category": "Product_Type", "measures": ["total"]}
_COUNTS = {"time": "day", "category": None, "measures": ["orders", "buyers"]}
_EMPTY = {"status": "ok", "marts": [], "stage2_unpublished": False}


def _create_registry(admin):
    with admin.transaction():
        admin.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(_OWNER)))
        admin.execute(sql.SQL("""
            CREATE TABLE {} (
                mart_name text NOT NULL,
                table_name text NOT NULL,
                source_id text NOT NULL,
                metric_id text NOT NULL,
                version bigint NOT NULL,
                ref text NOT NULL,
                checksum text NOT NULL,
                idempotency_key text NOT NULL,
                source_stamp text NOT NULL,
                column_roles jsonb NOT NULL,
                data_as_of timestamptz,
                category_policy_sha256 text,
                published_at timestamptz NOT NULL,
                PRIMARY KEY (mart_name, version),
                UNIQUE (mart_name, idempotency_key)
            );
            GRANT SELECT (mart_name, table_name, source_id, metric_id, version, ref, checksum,
                          source_stamp, column_roles, published_at) ON {} TO stage2_reader
        """).format(_REGISTRY, _REGISTRY))


@pytest.fixture
def dynamic(postgres):
    admin, params = postgres
    schema, owner = sql.Identifier(_SCHEMA), sql.Identifier(_OWNER)
    admin.execute(sql.SQL("CREATE ROLE {}").format(owner))
    admin.execute(sql.SQL("CREATE SCHEMA {} AUTHORIZATION {}").format(schema, owner))
    try:
        admin.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO stage2_reader").format(schema))
        _create_registry(admin)
        yield admin, lambda **kwargs: psycopg.connect(**params, user="stage2_reader", **kwargs)
    finally:
        admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))
        admin.execute(sql.SQL("DROP ROLE {}").format(owner))


def _create_mart(admin, name, roles=_TOTAL):
    relation = sql.Identifier(_SCHEMA, name)
    category = roles["category"]
    measures = roles["measures"]
    columns = {"version": "bigint", "day": "date"}
    if category is not None:
        columns[category] = "text"
    columns.update({measure: "bigint" if measure == "orders" else "numeric" for measure in measures})
    definitions = [sql.SQL("{} {} NOT NULL").format(sql.Identifier(column), sql.SQL(kind))
                   for column, kind in columns.items()]
    with admin.transaction():
        admin.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(_OWNER)))
        admin.execute(sql.SQL("CREATE TABLE {} ({})").format(relation, sql.SQL(", ").join(definitions)))
        admin.execute(sql.SQL("GRANT SELECT ({}) ON {} TO stage2_reader").format(
            sql.SQL(", ").join(map(sql.Identifier, columns)), relation,
        ))
    return relation


def _publish(admin, name, version, rows, roles=_TOTAL, *, retry_key=None):
    with admin.transaction(), admin.cursor() as cursor:
        result = cursor.execute(sql.SQL("""
            INSERT INTO {} (mart_name, table_name, source_id, metric_id, version, ref, checksum,
                            idempotency_key, source_stamp, column_roles, data_as_of, category_policy_sha256,
                            published_at)
            VALUES (%s, %s, %s, 'daily.metric', %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s)
            ON CONFLICT (mart_name, idempotency_key) DO NOTHING
        """).format(_REGISTRY), (name, name, _SOURCE_ID, version, f"private ref {version}", "a" * 64,
                               f"private key {retry_key or version}", _STAMP, json.dumps(roles), _PUBLISHED,
                               "b" * 64, _PUBLISHED))
        if result.rowcount:
            relation = sql.Identifier(_SCHEMA, name)
            placeholders = sql.SQL(", ").join(sql.Placeholder() for _ in range(
                2 + (roles["category"] is not None) + len(roles["measures"])
            ))
            cursor.executemany(sql.SQL("INSERT INTO {} VALUES ({})").format(relation, placeholders),
                               [(version, *row) for row in rows])


def _key(mart):
    return mart["binding_id"], mart["mart_id"]


def test_registered_shapes_and_public_fields(dynamic):
    admin, read = dynamic
    with read() as conn:
        catalog = Stage2MartCatalog(conn)
        assert catalog.list_marts() == _EMPTY

        category = "Daily_Product_Totals"
        _create_mart(admin, category, _CATEGORY)
        _create_mart(admin, "daily_audience", _COUNTS)
        _create_mart(admin, "unregistered")
        assert catalog.list_marts() == _EMPTY

        _publish(admin, category, 1, [(_DAY, "previous", 99)], _CATEGORY)
        category_rows = [(_DAY, "Classic", Decimal("12.50")), (_DAY, "Player's choice", Decimal("1.25"))]
        _publish(admin, category, 2, category_rows, _CATEGORY)
        _publish(admin, "daily_audience", 1, [(_DAY, 7, 3)], _COUNTS)
        _publish(admin, category, 3, [(_DAY, "retry", 100)], _CATEGORY, retry_key=1)

        result = catalog.list_marts()
        assert result["status"] == "ok" and result["stage2_unpublished"] is False
        totals, counts = result["marts"]
        assert _key(totals) == _key(catalog.list_marts()["marts"][0])
        assert totals["mart_id"] == category and totals["published_version"] == 2
        assert totals["source_id"] == _SOURCE_ID and totals["published_at"] == _PUBLISHED
        assert totals["source_table"] == "sales.order_items" and counts["published_version"] == 1

        key = _key(totals)
        overview = catalog.overview(*key)
        assert overview["mart"] == totals
        assert overview["row_count"] == {"status": "ok", "value": 2}
        assert overview["grain"] == "day"
        assert overview["measures"] == ["total"] and overview["dimensions"] == ["Product_Type"]
        assert overview["missing_fields"] == ("description",)
        count_overview = catalog.overview(*_key(counts))
        assert count_overview["measures"] == ["orders", "buyers"] and count_overview["dimensions"] == []
        preview = catalog.preview(*key)
        assert preview["columns"] == ["day", "Product_Type", "total"]
        assert preview["rows"] == [
            {"day": day, "Product_Type": product, "total": total} for day, product, total in category_rows
        ]
        assert catalog.preview(*key, sort_by="total", limit=1)["rows"] == preview["rows"][1:]
        assert catalog.preview(*key, filters={"Product_Type": "Player's choice"})["rows"] == preview["rows"][1:]
        assert catalog.simple_preview(*key, offset=0, search="CLASSIC")["rows"] == preview["rows"][:1]
        assert catalog.preview(*key, filters={"Product_Type": "' OR TRUE --"})["rows"] == []
        assert catalog.preview(*_key(counts))["rows"] == [{"day": _DAY, "orders": 7, "buyers": Decimal("3")}]
        lineage = catalog.lineage(*key)
        assert lineage["edges"] == [{"kind": "lineage", "from": "sales.order_items", "to": category}]

        masked = Stage2MartCatalog(conn, masks={(_SCHEMA, category): {"Product_Type"}})
        assert masked.preview(*key)["masked_columns"] == ["Product_Type"]
        assert masked.simple_preview(*key, offset=0, search="CLASSIC")["rows"] == []
        with pytest.raises(CatalogRequestError, match="invalid_sort"):
            masked.preview(*key, sort_by="Product_Type")

        output = repr((result, overview, preview, lineage))
        for private in ("/private/", "private ref", "private key", "a" * 64, "b" * 64):
            assert private not in output


@pytest.mark.parametrize("change", [
    "UPDATE {registry} SET table_name = 'other' WHERE version = 2",
    "UPDATE {registry} SET source_id = 'src_other' WHERE version = 2",
    "UPDATE {registry} SET metric_id = 'invalid metric' WHERE version = 2",
    "UPDATE {registry} SET checksum = 'invalid' WHERE version = 2",
    "UPDATE {registry} SET source_stamp = 'invalid' WHERE version = 2",
    "UPDATE {registry} SET column_roles = column_roles || jsonb_build_object('other', 1) WHERE version = 2",
    "UPDATE {registry} SET column_roles = jsonb_build_object('time', 'day', 'category', 'day',"
    " 'measures', jsonb_build_array('total')) WHERE version = 2",
    "UPDATE {registry} SET published_at = 'infinity' WHERE version = 2",
    "ALTER TABLE {registry} DROP CONSTRAINT stage2_mart_registry_pkey",
    "REVOKE SELECT (column_roles) ON {registry} FROM stage2_reader",
    "DROP TABLE {mart}",
    "ALTER TABLE {mart} ADD COLUMN unexpected text",
    "ALTER TABLE {mart} ALTER COLUMN total TYPE text",
    "ALTER TABLE {mart} ENABLE ROW LEVEL SECURITY",
    "REVOKE SELECT (total) ON {mart} FROM stage2_reader",
])
def test_invalid_current_registration_is_hidden(dynamic, change):
    admin, read = dynamic
    relation = _create_mart(admin, "daily_sales")
    _publish(admin, "daily_sales", 1, [(_DAY, 5)])
    with read() as conn:
        catalog = Stage2MartCatalog(conn)
        [old] = catalog.list_marts()["marts"]
        _publish(admin, "daily_sales", 2, [(_DAY, 7)])
        [head] = catalog.list_marts()["marts"]
        assert _key(old) != _key(head)
        admin.execute(sql.SQL(change).format(registry=_REGISTRY, mart=relation))
        assert catalog.list_marts() == _EMPTY
        for mart in (old, head):
            assert catalog.overview(*_key(mart)) == {"status": "missing"}
            assert catalog.preview(*_key(mart)) == {"status": "missing"}
            assert catalog.lineage(*_key(mart)) == {"status": "missing"}


def test_dynamic_registry_supersedes_same_mart_in_legacy_store(installed):
    store, admin, read = installed
    publish_legacy(store)
    name = "daily_sales"
    admin.execute(sql.SQL("UPDATE {} SET mart_name = %s").format(sql.Identifier(_SCHEMA, "stage2_state")), (name,))
    with read() as conn:
        catalog = Stage2MartCatalog(conn)
        [legacy] = catalog.list_marts()["marts"]
        assert catalog.preview(*_key(legacy))["status"] == "ok"
        legacy_overview = catalog.overview(*_key(legacy))
        assert legacy_overview["measures"] is None and legacy_overview["dimensions"] is None
        _create_registry(admin)
        assert catalog.overview(*_key(legacy)) == legacy_overview
        _create_mart(admin, name)
        _publish(admin, name, 1, [(_DAY, 7)])

        [current] = catalog.list_marts()["marts"]
        assert _key(current) != _key(legacy)
        assert catalog.overview(*_key(legacy)) == {"status": "missing"}
        assert catalog.preview(*_key(current))["rows"] == [{"day": _DAY, "total": Decimal("7")}]


def test_preview_uses_the_snapshot_that_selected_the_registry_head(dynamic):
    admin, read = dynamic
    _create_mart(admin, "daily_sales")
    _publish(admin, "daily_sales", 1, [(_DAY, 5)])
    observed = []

    class AdvancingCursor(psycopg.Cursor):
        def execute(self, query, params=None, **kwargs):
            statement = query.as_string(self) if isinstance(query, sql.Composable) else query
            if not observed and statement.startswith('SELECT "day", "total" FROM ONLY'):
                observed.append(super().execute("""
                    SELECT current_setting('transaction_isolation') AS isolation,
                           current_setting('transaction_read_only') AS read_only
                """).fetchone())
                _publish(admin, "daily_sales", 2, [(_DAY, 7)])
            return super().execute(query, params, **kwargs)

    with read(cursor_factory=AdvancingCursor) as conn:
        catalog = Stage2MartCatalog(conn)
        [first] = catalog.list_marts()["marts"]
        assert catalog.preview(*_key(first))["rows"] == [{"day": _DAY, "total": Decimal("5")}]
        assert observed == [{"isolation": "repeatable read", "read_only": "on"}]
        assert catalog.preview(*_key(first)) == {"status": "missing"}
        [current] = catalog.list_marts()["marts"]
        assert catalog.preview(*_key(current))["rows"] == [{"day": _DAY, "total": Decimal("7")}]


@pytest.mark.parametrize("name", ["stage2_reserved", "PG_reserved", "Oid", "sales.revenue", "élan", "x" * 64])
def test_registry_rejects_invalid_mart_identifiers(dynamic, name):
    admin, read = dynamic
    if len(name) <= 63:
        _create_mart(admin, name)
        _publish(admin, name, 1, [(_DAY, 7)])
    else:
        _create_mart(admin, name[:63])
        _publish(admin, name, 1, [(_DAY, 7)])
    with read() as conn:
        assert Stage2MartCatalog(conn).list_marts() == _EMPTY


@pytest.mark.parametrize(("category", "measures"), [
    ("VERSION", ["total"]),
    ("PG_product", ["total"]),
    (None, ["DAY"]),
    (None, ["STAGE2_buyers"]),
    (None, ["orders", "orders"]),
])
def test_registry_rejects_invalid_column_identifiers(dynamic, category, measures):
    admin, read = dynamic
    name = "daily_sales"
    _create_mart(admin, name)
    _publish(admin, name, 1, [(_DAY, 7)])
    admin.execute(sql.SQL("UPDATE {} SET column_roles = %s::jsonb").format(_REGISTRY),
                  (json.dumps({"time": "day", "category": category, "measures": measures}),))
    with read() as conn:
        assert Stage2MartCatalog(conn).list_marts() == _EMPTY


def test_publisher_and_explorer_route_with_separate_roles(postgres):
    admin, params = postgres
    source = PublicationSource("test_shop", 2, "sales.order_items", "/private/silver.db")
    enrollment = PublicationEnrollment(source, "gold_test_shop")
    schema = sql.Identifier(enrollment.gold_target)
    registry = sql.Identifier(enrollment.gold_target, "stage2_mart_registry")
    target = MartTarget(source.source_id, "Daily_Products")

    admin.execute(sql.SQL("CREATE SCHEMA {} AUTHORIZATION stage2_provisioner").format(schema))
    try:
        provision_stage2_mart_registry(
            enrollment, connect=lambda: psycopg.connect(**params, user="stage2_provisioner"),
        )
        admin.execute(sql.SQL("""
            GRANT USAGE, CREATE ON SCHEMA {schema} TO stage2_writer;
            GRANT SELECT, INSERT ON {registry} TO stage2_writer;
            GRANT USAGE ON SCHEMA {schema} TO stage2_reader;
            GRANT SELECT ON {registry} TO stage2_reader;
            ALTER DEFAULT PRIVILEGES FOR ROLE stage2_writer IN SCHEMA {schema}
                GRANT SELECT ON TABLES TO stage2_reader
        """).format(schema=schema, registry=registry))

        reader = lambda: psycopg.connect(**params, user="stage2_reader")
        store = create_stage2_dynamic_gold_store(
            enrollment, target=target, metric_id="products.total", category_column="product_type",
            connect_read=reader, connect_write=lambda: psycopg.connect(**params, user="stage2_writer"),
        )
        rows = [(_DAY.isoformat(), "Classic", Decimal("5.00"))]
        receipt = store.publish_and_register(target, rows, idempotency_key="first", before_commit=lambda: True)
        updated = store.publish_and_register(
            target, [(_DAY.isoformat(), "New", Decimal("8.00"))],
            idempotency_key="current", before_commit=lambda: True,
        )
        assert store.publish_and_register(
            target, rows, idempotency_key="first", before_commit=lambda: True,
        ) == receipt
        assert store.read_registered("products.total") == updated

        targets = TargetRegistry([{
            "id": "isolated", "name": "Fixture", "tab": "mart", "engine": "postgresql",
            "host": "127.0.0.1", "port": params["port"], "database": params["dbname"], "tls": "disable",
        }])
        read = build_reader(targets, [], stage2_enabled=True)
        explorer = targets.resolve("isolated")
        with reader() as connection:
            handle = SimpleNamespace(connection=connection)
            [mart] = read(explorer, handle, "batch.list", {})["marts"]
            args = {"binding_id": mart["binding_id"], "mart_id": mart["mart_id"]}
            overview = read(explorer, handle, "batch.overview", args)
            page = read(explorer, handle, "batch.simple_preview", {**args, "offset": 0, "search": ""})
            lineage = read(explorer, handle, "batch.lineage", args)

        wire = json.loads(json.dumps([overview, page], default=_json_value, allow_nan=False))
        published_at = admin.execute(sql.SQL("SELECT published_at FROM {} WHERE version = %s").format(registry),
                                     (updated.version,)).fetchone()[0]
        assert mart["published_version"] == 2
        assert wire[0]["mart"]["published_at"] == wire[1]["publication"]["published_at"] == published_at.isoformat()
        assert wire[0]["measures"] == ["total"] and wire[0]["dimensions"] == ["product_type"]
        assert wire[1]["rows"] == [{"day": _DAY.isoformat(), "product_type": "New", "total": "8.00"}]
        assert lineage["edges"] == [{"kind": "lineage", "from": source.relation, "to": target.name}]
    finally:
        admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))
