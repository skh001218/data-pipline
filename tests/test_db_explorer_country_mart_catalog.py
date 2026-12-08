"""Country catalog contracts against synthetic publications in disposable PostgreSQL."""

from dataclasses import replace
from hashlib import sha256
import json
from uuid import uuid4

import psycopg
from psycopg.types.json import Jsonb
import pytest

from db_explorer.country_mart_catalog import COUNTRY_MART_ID, CountryInstallationReceipt, CountryMartCatalog
from test_db_explorer_mart_catalog import _container, _docker, _wait_for


_SQL = b"\n  SELECT '<fixture>', %s\r\n\n"
_DIGEST = sha256(_SQL).hexdigest()
_RECEIPT = CountryInstallationReceipt(version=1, ref="opaque fixture:publication/v1", checksum="a" * 64)
_NEXT = CountryInstallationReceipt(version=2, ref="another opaque ref", checksum="b" * 64)
_PIN = {
    "relation": "retail_gold_work.silver", "relation_oid": "12345", "upstream_version": 4,
    "generation": "airflow:" + "c" * 64, "binding_id": "d" * 64, "boundary": "e" * 64, "pin_sha256": "f" * 64,
    "upstream_approval_sha256": "internal-approval", "system_id": "internal-system",
    "bronze": {
        "iceberg": {
            "baseline": {"table": "bronze.online_retail_ii_snapshot", "uuid": "internal-uuid"},
            "entity": {"table": "bronze.online_retail_ii_customer_changes"},
            "item": {"table": "bronze.retail_order_items_events"},
        },
        "baseline_id": 3968911686225214885, "item": {"snapshot": None, "watermark": "internal-watermark"},
        "entity_ack_lsn": "internal-lsn",
    },
}
_COMPARISON = {
    "status": "matched_operating_raw_oracle_to_pinned_operating_silver",
    "raw": {"pin": {"relation": "retail.order_items", "mvcc_snapshot": "internal-mvcc"}},
    "silver": _PIN,
    "row_fingerprints_match_certified_cut": ["customers", "order_items", "orders", "products"],
    "evidence": {"path": "internal-path"},
}
_SOURCE_BINDING = {"silver_pin": _PIN, "execution_sql_sha256": _DIGEST, "scope": "internal-scope",
                   "approval_card_sha256": "internal-card", "snapshot": "internal-snapshot"}
_DETAILS = ("overview", "lineage", "build_sql")
_HEAD_MISMATCH = {"status": "unavailable", "reason": "publication_head_mismatch"}


@pytest.fixture(scope="module")
def database_params():
    password = uuid4().hex
    with _container("postgres:18.7", 5432, "-e", f"POSTGRES_PASSWORD={password}") as (name, port):
        _wait_for(lambda: _docker("exec", name, "pg_isready", "-h", "127.0.0.1", check=False))
        yield dict(host="127.0.0.1", port=port, dbname="postgres", password=password, connect_timeout=5)


@pytest.fixture
def country(database_params):
    queries = []

    class RecordingCursor(psycopg.Cursor):
        def execute(self, query, params=None, **kwargs):
            queries.append(query)
            return super().execute(query, params, **kwargs)

    with psycopg.connect(**database_params, user="postgres", autocommit=True) as admin:
        admin.execute("""
            CREATE SCHEMA gold_retail_slack;
            CREATE TABLE gold_retail_slack.country_daily_publication (
                version bigint PRIMARY KEY, ref text NOT NULL, checksum text NOT NULL, source_binding jsonb
            );
            CREATE TABLE gold_retail_slack.country_daily_head (
                singleton boolean PRIMARY KEY CHECK (singleton), version bigint
            );
            CREATE TABLE gold_retail_slack.country_daily_rows (version bigint, marker text);
            CREATE VIEW gold_retail_slack.country_daily_sales AS
                SELECT marker FROM gold_retail_slack.country_daily_rows
                WHERE version = (SELECT version FROM gold_retail_slack.country_daily_head WHERE singleton);
            CREATE ROLE country_fixture_reader LOGIN;
            GRANT USAGE ON SCHEMA gold_retail_slack TO country_fixture_reader;
            GRANT SELECT ON gold_retail_slack.country_daily_head TO country_fixture_reader;
            GRANT SELECT (version, ref, checksum, source_binding) ON gold_retail_slack.country_daily_publication
                TO country_fixture_reader;
            GRANT SELECT ON gold_retail_slack.country_daily_sales TO country_fixture_reader;
        """)
        admin.execute(psycopg.sql.SQL("ALTER ROLE country_fixture_reader PASSWORD {}").format(
            psycopg.sql.Literal(database_params["password"])))
        try:
            # A later stored version already exists. The singleton alone determines which rows are served.
            for receipt in (_RECEIPT, _NEXT):
                admin.execute("INSERT INTO gold_retail_slack.country_daily_publication VALUES (%s, %s, %s, %s)",
                              (receipt.version, receipt.ref, receipt.checksum, Jsonb(_SOURCE_BINDING)))
            admin.execute("""
                INSERT INTO gold_retail_slack.country_daily_head VALUES (true, 1);
                INSERT INTO gold_retail_slack.country_daily_rows VALUES (1, 'hidden'), (1, 'hidden'), (2, 'later');
            """)
            with psycopg.connect(**database_params, user="country_fixture_reader", cursor_factory=RecordingCursor,
                                 options="-c search_path=pg_catalog -c statement_timeout=5000") as reader:
                yield admin, reader, queries
        finally:
            admin.execute("DROP SCHEMA gold_retail_slack CASCADE; DROP ROLE country_fixture_reader")


def _selection(catalog):
    result = catalog.list_marts()
    assert result["status"] == "ok"
    mart, = result["marts"]
    return mart["binding_id"], mart["mart_id"]


def _set_source_binding(admin, value):
    admin.execute("UPDATE gold_retail_slack.country_daily_publication SET source_binding = %s WHERE version = 1",
                  (Jsonb(value),))


def test_active_registered_publication_lists_one_mart_and_counts_only_the_view(country):
    _, connection, queries = country
    catalog = CountryMartCatalog(connection, receipt=_RECEIPT)
    selection = _selection(catalog)
    listing = catalog.list_marts()
    mart, = listing["marts"]
    assert mart["mart_id"] == COUNTRY_MART_ID
    assert mart["published_version"] == 1 and mart["state"] == "published"
    assert mart["has_publication"] is True and mart["published_generation"] is None
    assert _RECEIPT.ref not in json.dumps(mart) and _RECEIPT.checksum not in json.dumps(mart)
    assert not any("count(*)" in query for query in queries)
    overview = catalog.overview(*selection)
    assert overview["mart"] == mart
    assert overview["row_count"] == {"status": "ok", "value": 2}
    assert "hidden" not in json.dumps(overview)
    assert queries[-1] == "SELECT pg_catalog.count(*) AS row_count FROM gold_retail_slack.country_daily_sales"
    assert connection.info.transaction_status == psycopg.pq.TransactionStatus.IDLE


def test_count_pins_the_read_only_snapshot_across_a_head_change(country):
    admin, connection, _ = country
    catalog = CountryMartCatalog(connection, receipt=_RECEIPT)
    selection = _selection(catalog)
    original_factory = connection.cursor_factory

    class SwitchHeadCursor(original_factory):
        def execute(self, query, params=None, **kwargs):
            result = super().execute(query, params, **kwargs)
            if "FROM gold_retail_slack.country_daily_head AS h" in query:
                with original_factory(connection) as check:
                    assert check.execute("SHOW transaction_isolation").fetchone() == ("repeatable read",)
                    assert check.execute("SHOW transaction_read_only").fetchone() == ("on",)
                admin.execute("UPDATE gold_retail_slack.country_daily_head SET version = 2")
            return result

    connection.cursor_factory = SwitchHeadCursor
    assert catalog.overview(*selection)["row_count"] == {"status": "ok", "value": 2}
    connection.cursor_factory = original_factory
    for method in _DETAILS:
        assert getattr(catalog, method)(*selection) == _HEAD_MISMATCH

    replacement = CountryMartCatalog(connection, receipt=_NEXT)
    new_selection = _selection(replacement)
    assert new_selection != selection
    assert replacement.overview(*new_selection)["row_count"] == {"status": "ok", "value": 1}
    for method in _DETAILS:
        assert getattr(replacement, method)(*selection) == {"status": "missing"}
    admin.execute("UPDATE gold_retail_slack.country_daily_head SET version = 1")
    assert catalog.overview(*selection)["row_count"]["value"] == 2
    assert replacement.overview(*new_selection) == _HEAD_MISMATCH


@pytest.mark.parametrize("receipt", [None, replace(_RECEIPT, status="staged"),
                                    replace(_RECEIPT, registration_id="daily_sales"),
                                    replace(_RECEIPT, version=True), replace(_RECEIPT, version=0),
                                    replace(_RECEIPT, ref=""), replace(_RECEIPT, checksum="z" * 64)])
def test_missing_or_invalid_registration_never_touches_database(receipt):
    catalog = CountryMartCatalog(None, receipt=receipt)
    error = {"status": "unavailable", "reason": "registration_unavailable"}
    assert catalog.list_marts() == {**error, "marts": []}
    for method in _DETAILS:
        assert getattr(catalog, method)("a" * 64, COUNTRY_MART_ID) == error


@pytest.mark.parametrize("receipt", [_NEXT, replace(_RECEIPT, ref=_RECEIPT.ref + " "),
                                    replace(_RECEIPT, checksum="b" * 64)])
def test_exact_registered_tuple_must_match_active_publication(country, receipt):
    _, connection, queries = country
    catalog = CountryMartCatalog(connection, receipt=receipt, sql_bytes=_SQL)
    assert catalog.list_marts() == {**_HEAD_MISMATCH, "marts": []}
    assert len(queries) == 2


@pytest.mark.parametrize(("mutation", "status", "reason"), [
    ("UPDATE gold_retail_slack.country_daily_head SET version = NULL", "missing", "unpublished"),
    ("DELETE FROM gold_retail_slack.country_daily_head", "unavailable", "publication_head_mismatch"),
    ("UPDATE gold_retail_slack.country_daily_head SET version = 3", "unavailable", "publication_head_mismatch"),
    ("DROP VIEW gold_retail_slack.country_daily_sales", "unavailable", "serving_structure_mismatch"),
])
def test_missing_head_or_view_is_closed(country, mutation, status, reason):
    admin, connection, queries = country
    catalog = CountryMartCatalog(connection, receipt=_RECEIPT)
    selection = _selection(catalog)
    admin.execute(mutation)
    expected = {"status": status, "reason": reason}
    assert catalog.list_marts() == {**expected, "marts": []}
    for method in _DETAILS:
        assert getattr(catalog, method)(*selection) == expected
    assert not any("count(*)" in query for query in queries)


def test_binding_scope_includes_reference_and_checksum_and_rejects_other_marts(country):
    admin, connection, queries = country
    first = CountryMartCatalog(connection, receipt=_RECEIPT)
    selection = _selection(first)
    for field, value in (("ref", "new reference"), ("checksum", "b" * 64)):
        admin.execute(psycopg.sql.SQL(
            "UPDATE gold_retail_slack.country_daily_publication SET {} = %s WHERE version = 1"
        ).format(psycopg.sql.Identifier(field)), (value,))
        changed = CountryMartCatalog(connection, receipt=replace(_RECEIPT, **{field: value}))
        assert _selection(changed) != selection
        queries.clear()
        for name in _DETAILS:
            detail = getattr(changed, name)
            assert detail(*selection) == {"status": "missing"}
            for mart in ("daily_event_totals", "daily_sales", "order_tier", "orders_by_tier"):
                assert detail(selection[0], mart) == {"status": "missing"}
        assert queries == []
        admin.execute(psycopg.sql.SQL(
            "UPDATE gold_retail_slack.country_daily_publication SET {} = %s WHERE version = 1"
        ).format(psycopg.sql.Identifier(field)), (getattr(_RECEIPT, field),))


def test_lineage_projects_only_verified_fields_for_the_same_silver_cut(country):
    _, connection, queries = country
    catalog = CountryMartCatalog(connection, receipt=replace(_RECEIPT, comparison=_COMPARISON))
    lineage = catalog.lineage(*_selection(catalog))
    assert lineage["status"] == "ok" and lineage["missing"] == []
    names = ["retail.order_items", "bronze.online_retail_ii_snapshot", "retail_gold_work.silver",
             "gold_retail_slack.country_daily_sales"]
    assert [node["name"] for node in lineage["nodes"]] == names
    assert [(edge["from"], edge["to"]) for edge in lineage["edges"]] == list(zip(names, names[1:]))
    pin = lineage["silver_pin"]
    assert pin == {"relation": names[2], "partition": "order_items", **{
        key: _PIN[key] for key in ("relation_oid", "upstream_version", "generation", "binding_id", "boundary", "pin_sha256")
    }, "bronze": {
        "baseline": {"table": names[1], "snapshot_id": "3968911686225214885"},
        "entity_capture": {"table": "bronze.online_retail_ii_customer_changes"},
        "item_lane": {"table": "bronze.retail_order_items_events", "snapshot_id": None},
    }}
    assert "internal" not in json.dumps(lineage)
    assert not any("count(*)" in query or "FROM gold_retail_slack.country_daily_sales" in query for query in queries)


@pytest.mark.parametrize(("comparison", "live_pin", "status", "reason"), [
    (None, _PIN, "missing", "lineage_evidence_missing"),
    (_COMPARISON, None, "missing", "lineage_evidence_missing"),
    ({**_COMPARISON, "row_fingerprints_match_certified_cut": ["orders"]}, _PIN,
     "unavailable", "lineage_evidence_invalid"),
    (_COMPARISON, {**_PIN, "boundary": "9" * 64}, "unavailable", "lineage_pin_mismatch"),
])
def test_lineage_missing_or_unmatched_cut_has_no_projection(country, comparison, live_pin, status, reason):
    admin, connection, _ = country
    _set_source_binding(admin, {**_SOURCE_BINDING, "silver_pin": live_pin})
    catalog = CountryMartCatalog(connection, receipt=replace(_RECEIPT, comparison=comparison))
    result = catalog.lineage(*_selection(catalog))
    assert result["status"] == status and result["reason"] == reason
    assert result["nodes"] == result["edges"] == []
    assert "silver_pin" not in result


def test_build_sql_preserves_exact_bytes_without_executing_or_linking_them(country):
    _, connection, queries = country
    catalog = CountryMartCatalog(connection, receipt=_RECEIPT, sql_bytes=_SQL)
    result = catalog.build_sql(*_selection(catalog))
    assert result["status"] == "ok" and result["dialect"] == "postgresql"
    assert result["published_version"] == 1 and result["refresh_mode"] == "full"
    full = result["full"]
    assert full["status"] == "ok" and full["sql_sha256"] == _DIGEST
    assert full["sql"].encode("utf-8") == _SQL and "%s" in full["sql"]
    assert full["summary"]["sources"] == []
    assert not any("<fixture>" in query or "count(*)" in query for query in queries)


@pytest.mark.parametrize(("sql_bytes", "live_digest", "status", "reason"), [
    (None, _DIGEST, "missing", "execution_receipt_missing"),
    (_SQL, None, "missing", "execution_receipt_missing"),
    (_SQL.rstrip(), _DIGEST, "unavailable", "execution_receipt_mismatch"),
    (_SQL, _RECEIPT.checksum, "unavailable", "execution_receipt_mismatch"),
    (_SQL, {_DIGEST: True}, "unavailable", "execution_receipt_mismatch"),
    (b"\xff", sha256(b"\xff").hexdigest(), "unavailable", "invalid_execution_evidence"),
])
def test_build_sql_absence_and_digest_mismatch_return_no_text(country, sql_bytes, live_digest, status, reason):
    admin, connection, queries = country
    _set_source_binding(admin, {**_SOURCE_BINDING, "execution_sql_sha256": live_digest})
    catalog = CountryMartCatalog(connection, receipt=_RECEIPT, sql_bytes=sql_bytes)
    assert catalog.build_sql(*_selection(catalog)) == {"status": status, "reason": reason}
    assert not any("count(*)" in query for query in queries)


def test_malformed_live_source_binding_is_unavailable(country):
    admin, connection, _ = country
    _set_source_binding(admin, ["internal-invalid-binding"])
    catalog = CountryMartCatalog(connection, receipt=replace(_RECEIPT, comparison=_COMPARISON), sql_bytes=_SQL)
    selection = _selection(catalog)
    assert catalog.lineage(*selection)["reason"] == "lineage_evidence_invalid"
    assert catalog.build_sql(*selection) == {"status": "unavailable", "reason": "invalid_execution_evidence"}
