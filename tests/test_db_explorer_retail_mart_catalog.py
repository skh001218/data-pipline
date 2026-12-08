"""Contracts for the opt-in Retail catalog and the disposable worker-schema readback."""

from copy import deepcopy
from decimal import Decimal
import json
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import psycopg
from psycopg.types.json import Jsonb
import pytest

from db_explorer import postgres
from db_explorer.admission import Rejected
from db_explorer.bootstrap import _json_value
from db_explorer.catalog_read import build_reader
from db_explorer.mart_catalog import BatchMartCatalog
from db_explorer.retail_mart_catalog import RetailMartCatalog, _publication
from db_explorer.runtime_auth import _retail_targets, configured_auth
from db_explorer.targets import TargetRegistry, UnknownTargetError
from test_db_explorer_mart_catalog import _container, _docker, _wait_for


_VIEWS = ("daily_sales", "order_tier", "orders_by_tier")
_BINDING = "a" * 64


def _registration(target_id, *, engine="postgresql", tab="mart", port=5432):
    return dict(id=target_id, name="Fixture", engine=engine, tab=tab, host="127.0.0.1", port=port,
                database="postgres", tls="disable")


def _receipt(version):
    generation = f"airflow:{version:064x}"
    return {
        "version": version, "base_version": version - 1, "generation": generation,
        "publication_ref": f"{generation}:publish:" + "b" * 64,
        "quality": {"passed": True},
        "input": {"binding_id": _BINDING, "binding": {"source_id": "online_retail_ii"},
                  "generation": generation, "interval_end": "2026-12-01T00:00:00Z"},
    }


@pytest.fixture
def registry():
    return TargetRegistry([
        _registration("retail"), _registration("b5"),
        _registration("operational", tab="operational"), _registration("clickhouse", engine="clickhouse"),
    ])


@pytest.mark.parametrize("configured", [None, "retail", [False], ["retail", "retail"], ["operational"], ["clickhouse"]])
def test_explicit_opt_in_requires_unique_registered_postgresql_mart_ids(registry, configured):
    with pytest.raises(ValueError):
        _retail_targets(registry, configured)
    with pytest.raises(UnknownTargetError):
        _retail_targets(registry, ["not-registered"])
    assert _retail_targets(registry, ["retail"]) == {registry.resolve("retail")}


def test_installation_forbids_sql_pane_overlap(tmp_path):
    path = tmp_path / "install.json"
    path.write_text(json.dumps({
        "connections": [_registration("retail")],
        "retail_mart_connections": ["retail"], "query_connections": ["retail"],
    }))
    with pytest.raises(ValueError, match="SQL query pane"), configured_auth(path, None):
        pytest.fail("installation enabled SQL for Retail")


def test_only_opted_in_target_uses_retail_and_legacy_artifacts_still_route(registry, monkeypatch):
    result = {"status": "ok", "marts": []}
    retail, b5 = Mock(return_value=result), Mock(return_value=result)
    method = Mock(return_value=result)
    monkeypatch.setattr(RetailMartCatalog, "list_marts", retail)
    monkeypatch.setattr(BatchMartCatalog, "list_marts", b5)
    monkeypatch.setattr(BatchMartCatalog, "method", method)
    handle = SimpleNamespace(connection=object())
    retail_target, b5_target = registry.resolve("retail"), registry.resolve("b5")
    assert build_reader(registry, [])(retail_target, handle, "batch.list", {}) == result
    args = {"binding_id": "b5-binding", "mart_id": "daily_event_totals"}
    artifacts = Mock(return_value={"source_config": "fixture"})
    read = build_reader(registry, [], artifacts, retail_targets=_retail_targets(registry, ["retail"]))
    assert read(retail_target, handle, "batch.list", {}) == result
    assert read(b5_target, handle, "batch.list", {}) == result
    assert read(retail_target, handle, "batch.method", args) == {"status": "unsupported"}
    assert read(b5_target, handle, "batch.method", args) == result
    artifacts.assert_called_once_with("b5", "b5-binding", "daily_event_totals")
    method.assert_called_once_with(**args, source_config="fixture")
    retail.assert_called_once_with()
    assert b5.call_count == 2
    with pytest.raises(Rejected, match="invalid_request"):
        read(retail_target, handle, "batch.overview", {**args, "sql": "SELECT 1"})


@pytest.mark.parametrize("mart_id", [
    None, "rows", "retail_gold_ctl.head", "daily_event_totals", "daily_sales_extra",
    "gold_online_retail_ii.daily_sales", 'daily_sales"; DROP VIEW other; --',
])
def test_unknown_mart_names_never_touch_connection(mart_id):
    connection = Mock()
    catalog = RetailMartCatalog(connection)
    assert catalog.overview(_BINDING, mart_id) == {"status": "missing"}
    assert catalog.simple_preview(_BINDING, mart_id, offset=0, search="", masked_columns=()) == {"status": "missing"}
    assert connection.mock_calls == []


def test_publication_requires_matching_head_receipt_and_passing_retail_generation():
    receipt = _receipt(1)
    head = dict(version=1, receipt=receipt, generation=receipt["generation"], receipts_match=True, is_latest=True)
    assert _publication(head)["status"] == "ok"
    assert _publication(dict(version=0, receipt={}, generation=None, receipts_match=None, is_latest=True)) == {
        "status": "missing", "reason": "unpublished",
    }
    bad_quality, bad_binding, bad_reference = (deepcopy(receipt) for _ in range(3))
    bad_quality["quality"]["passed"] = "true"
    bad_binding["input"]["binding"]["source_id"] = "rees46"
    bad_reference["publication_ref"] = _receipt(2)["publication_ref"]
    invalid = (
        None, {**head, "is_latest": False}, {**head, "receipts_match": None},
        {**head, "receipts_match": False}, {**head, "version": 2}, {**head, "generation": None},
        {**head, "receipt": bad_quality}, {**head, "receipt": bad_binding}, {**head, "receipt": bad_reference},
    )
    for record in invalid:
        assert _publication(record) == {"status": "unavailable", "reason": "publication_head_mismatch"}


@pytest.fixture
def retail_database():
    schema = os.environ.get("RETAIL_GOLD_SCHEMA_SQL")
    if not schema:
        pytest.skip("Set RETAIL_GOLD_SCHEMA_SQL to the Retail worker handoff schema.sql")
    password = uuid4().hex
    with _container("postgres:18.7", 5432, "-e", f"POSTGRES_PASSWORD={password}") as (name, port):
        _wait_for(lambda: _docker("exec", name, "pg_isready", "-h", "127.0.0.1", check=False))
        params = dict(host="127.0.0.1", port=port, dbname="postgres")
        with psycopg.connect(**params, user="postgres", password=password, autocommit=True) as admin:
            admin.execute(Path(schema).read_text())
            admin.execute("""
                CREATE VIEW gold_online_retail_ii.unregistered AS SELECT 1 AS id;
                CREATE ROLE retail_reader LOGIN;
                REVOKE TEMP ON DATABASE postgres FROM PUBLIC;
                REVOKE CREATE ON SCHEMA public FROM PUBLIC;
                GRANT USAGE ON SCHEMA retail_gold_ctl, gold_online_retail_ii TO retail_reader;
                GRANT SELECT ON retail_gold_ctl.head, retail_gold_ctl.publication TO retail_reader;
                GRANT SELECT ON gold_online_retail_ii.daily_sales, gold_online_retail_ii.order_tier,
                    gold_online_retail_ii.orders_by_tier TO retail_reader;
            """)
            admin.execute(psycopg.sql.SQL("ALTER ROLE retail_reader PASSWORD {}").format(psycopg.sql.Literal(password)))
            registry = TargetRegistry([_registration("retail", port=port)])
            yield admin, registry, params, password


def _publish(admin, version):
    receipt = _receipt(version)
    with admin.transaction():
        admin.execute("INSERT INTO retail_gold_ctl.publication VALUES (%s, %s, %s)",
                      (version, receipt["generation"], Jsonb(receipt)))
        admin.execute("UPDATE retail_gold_ctl.head SET version = %s, receipt = %s", (version, Jsonb(receipt)))


def _seed(admin):
    with admin.transaction():
        admin.execute("""
            INSERT INTO gold_online_retail_ii.rows VALUES
              ('daily_sales', '2026-12-01', '[5, 1, 2.999999999999999999, -2.001, 3]'),
              ('daily_sales', '2026-12-02', '[3, 0, 1.5, 0, 2]'),
              ('order_tier', 'masked-order', '["2026-12-01T00:01:00Z", "bronze", null, null, null, null,
                "simulated_change"]'),
              ('unregistered', '1', '[]');
        """)
        _publish(admin, 1)


def test_published_views_match_direct_counts_and_browser_contract(retail_database):
    admin, registry, _, password = retail_database
    target = registry.resolve("retail")
    read = build_reader(registry, [
        dict(connection="retail", schema="gold_online_retail_ii", table="order_tier", columns=["order_id"]),
    ], retail_targets=_retail_targets(registry, ["retail"]))
    with postgres.connect(target, "retail_reader", password) as connection:
        handle = SimpleNamespace(connection=connection)
        assert read(target, handle, "batch.list", {}) == {"status": "missing", "reason": "unpublished", "marts": []}
        args = {"binding_id": _BINDING, "mart_id": "daily_sales"}
        assert read(target, handle, "batch.overview", args) == {"status": "missing", "reason": "unpublished"}
        _seed(admin)
        marts = read(target, handle, "batch.list", {})["marts"]
        assert tuple(mart["mart_id"] for mart in marts) == _VIEWS
        for mart, expected_count in zip(marts, (2, 1, 0), strict=True):
            assert mart["binding_id"] == _BINDING and mart["state"] == "published"
            assert mart["published_version"] == 1 and mart["published_at"] is None
            assert mart["published_quality_passed"] is True
            mart_id = mart["mart_id"]
            direct = admin.execute(psycopg.sql.SQL("SELECT count(*) FROM {}").format(
                psycopg.sql.Identifier("gold_online_retail_ii", mart_id))).fetchone()[0]
            overview = read(target, handle, "batch.overview", {"binding_id": _BINDING, "mart_id": mart_id})
            assert overview["mart"] == mart
            assert direct == expected_count
            assert overview["row_count"] == {"status": "ok", "value": direct}
            assert "published_at" in overview["missing_fields"]
        assert read(target, handle, "batch.overview", {**args, "binding_id": "f" * 64}) == {"status": "missing"}
        preview = read(target, handle, "batch.simple_preview", {**args, "offset": 0, "search": "2026-12-01"})
        assert preview["status"] == "ok" and len(preview["rows"]) == 1
        assert preview["rows"][0]["net_amount"] == Decimal("2.999999999999999999")
        wire = json.loads(json.dumps(preview, default=_json_value))
        assert wire["rows"][0]["net_amount"] == "2.999999999999999999"
        assert preview["publication"] == {
            "generation": _receipt(1)["generation"], "published_at": None, "quality_passed": True, "quality_ref": None,
        }
        tier = {**args, "mart_id": "order_tier", "offset": 0, "search": ""}
        masked = read(target, handle, "batch.simple_preview", tier)
        assert masked["masked_columns"] == ["order_id"] and masked["rows"][0]["order_id"] is None
        assert masked["rows"][0]["data_origin"] == "simulated_change"
        assert read(target, handle, "batch.simple_preview", {**tier, "search": "masked-order"})["rows"] == []
        with pytest.raises(Rejected, match="invalid_sort"):
            read(target, handle, "batch.simple_preview", {**tier, "sort_by": "order_id"})
        with pytest.raises(psycopg.errors.InsufficientPrivilege), connection.transaction():
            connection.execute("SELECT model FROM gold_online_retail_ii.rows")

        mismatch = {"status": "unavailable", "reason": "serving_structure_mismatch"}
        admin.execute("ALTER VIEW gold_online_retail_ii.daily_sales RENAME COLUMN lines TO changed_lines")
        assert read(target, handle, "batch.list", {}) == mismatch
        assert read(target, handle, "batch.overview", args) == mismatch
        admin.execute("""
            DROP VIEW gold_online_retail_ii.daily_sales;
            CREATE TABLE gold_online_retail_ii.daily_sales (
                business_date date, lines bigint, cancel_lines bigint, net_amount numeric,
                cancel_amount numeric, normal_orders bigint
            );
        """)
        assert read(target, handle, "batch.overview", args) == mismatch
        assert connection.info.transaction_status == psycopg.pq.TransactionStatus.IDLE


def test_count_and_head_stay_on_one_read_only_snapshot(retail_database):
    admin, _, params, password = retail_database
    _seed(admin)

    class SnapshotCursor(psycopg.Cursor):
        def execute(self, query, params=None, **kwargs):
            result = super().execute(query, params, **kwargs)
            if isinstance(query, str) and "FROM retail_gold_ctl.head AS h" in query:
                with self.connection.cursor() as check:
                    assert check.execute("SHOW transaction_read_only").fetchone()[0] == "on"
                    assert check.execute("SHOW transaction_isolation").fetchone()[0] == "repeatable read"
                with admin.transaction():
                    admin.execute("DELETE FROM gold_online_retail_ii.rows WHERE model = 'daily_sales'")
                    _publish(admin, 2)
            return result

    with psycopg.connect(**params, user="retail_reader", password=password, cursor_factory=SnapshotCursor) as connection:
        overview = RetailMartCatalog(connection).overview(_BINDING, "daily_sales")
        assert overview["mart"]["published_version"] == 1
        assert overview["row_count"] == {"status": "ok", "value": 2}

    with psycopg.connect(**params, user="retail_reader", password=password) as connection:
        catalog = RetailMartCatalog(connection)
        overview = catalog.overview(_BINDING, "daily_sales")
        assert overview["mart"]["published_version"] == 2
        assert overview["row_count"] == {"status": "ok", "value": 0}
        admin.execute("UPDATE retail_gold_ctl.head SET receipt = '{}'::jsonb")
        assert catalog.overview(_BINDING, "daily_sales") == {
            "status": "unavailable", "reason": "publication_head_mismatch",
        }
