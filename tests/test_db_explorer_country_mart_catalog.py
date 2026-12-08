"""Country catalog contracts against synthetic publications in disposable PostgreSQL."""

from dataclasses import replace
from datetime import date
from decimal import Decimal
from hashlib import sha256
import json
from uuid import uuid4

import psycopg
from psycopg.types.json import Jsonb
import pytest

from db_explorer.country_mart_catalog import COUNTRY_MART_ID, CountryInstallationReceipt, CountryMartCatalog
from db_explorer.pg_catalog import CatalogRequestError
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
_COLUMNS = [
    "business_date", "country", "lines", "cancel_lines", "net_amount", "cancel_amount",
    "normal_orders", "sales_excluding_cancellations",
]
_SERVING_DAY = date(2011, 1, 1)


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
            queries.append(query.as_string(self) if isinstance(query, psycopg.sql.Composable) else query)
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
            CREATE TABLE gold_retail_slack.country_daily_rows (
                version bigint, business_date date, country text, lines bigint, cancel_lines bigint,
                net_amount numeric, cancel_amount numeric, normal_orders bigint,
                sales_excluding_cancellations numeric, PRIMARY KEY (version, business_date, country)
            );
            CREATE VIEW gold_retail_slack.country_daily_sales AS
                SELECT business_date, country, lines, cancel_lines, net_amount, cancel_amount,
                       normal_orders, sales_excluding_cancellations
                FROM gold_retail_slack.country_daily_rows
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
                INSERT INTO gold_retail_slack.country_daily_rows VALUES
                    (1, '2011-01-01', 'hidden Canada', 5, 0, 2.50, 0, 4, 2.50),
                    (1, '2011-01-01', 'Côte d''Ivoire 100%', 5, 1, 1.25, -0.25, 3, 1.50),
                    (2, '2011-01-02', 'later', 8, 0, 9.50, 0, 6, 9.50);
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


def test_preview_keeps_receipt_and_rows_on_one_read_only_snapshot(country, monkeypatch):
    admin, connection, queries = country
    catalog = CountryMartCatalog(connection, receipt=_RECEIPT)
    selection = _selection(catalog)
    original_factory = connection.cursor_factory

    class SwitchHeadCursor(original_factory):
        def execute(self, query, params=None, **kwargs):
            result = super().execute(query, params, **kwargs)
            if isinstance(query, str) and "FROM gold_retail_slack.country_daily_head AS h" in query:
                with original_factory(connection) as check:
                    assert check.execute("SHOW transaction_isolation").fetchone() == ("repeatable read",)
                    assert check.execute("SHOW transaction_read_only").fetchone() == ("on",)
                # This commits on a second connection, after the reader's head query and before its row query.
                admin.execute("UPDATE gold_retail_slack.country_daily_head SET version = 2")
            return result

    with monkeypatch.context() as patch:
        patch.setattr(connection, "cursor_factory", SwitchHeadCursor)
        page = catalog.simple_preview(*selection, masked_columns=[], offset=0, search="")

    assert [row["country"] for row in page["rows"]] == ["Côte d'Ivoire 100%", "hidden Canada"]
    queries.clear()
    assert catalog.preview(*selection, masked_columns=[]) == _HEAD_MISMATCH
    assert catalog.simple_preview(*selection, masked_columns=[], offset=0, search="") == _HEAD_MISMATCH
    assert len(queries) == 4  # Each stale request only sets the transaction mode and checks the head.
    replacement = CountryMartCatalog(connection, receipt=_NEXT)
    assert replacement.preview(*selection, masked_columns=[]) == {"status": "missing"}
    assert [row["country"] for row in replacement.preview(*_selection(replacement), masked_columns=[])["rows"]] == [
        "later",
    ]


def test_preview_paginates_the_3237_row_publication(country):
    admin, connection, _ = country
    admin.execute("""
        INSERT INTO gold_retail_slack.country_daily_rows
        SELECT 1, DATE '2011-01-02' + (n - 1) / 3, 'Market ' || (n - 1) % 3,
               5, 0, 10.50, 0, 1, 10.50
        FROM pg_catalog.generate_series(3235, 1, -1) AS fixture(n)
    """)
    catalog = CountryMartCatalog(connection, receipt=_RECEIPT)
    selection = _selection(catalog)
    overview = catalog.overview(*selection)
    assert overview["row_count"] == {"status": "ok", "value": 3237}
    assert overview["mart"]["published_version"] == 1
    page = catalog.simple_preview(*selection, masked_columns=[], offset=0, search="")
    assert page == {
        "status": "ok", "columns": _COLUMNS, "masked_columns": [],
        "rows": catalog.preview(*selection, masked_columns=[])["rows"],
        "offset": 0, "estimated_rows": None, "limit": 20, "has_more": True, "limit_reached": True,
        "publication": {"generation": None, "published_at": None, "quality_passed": None, "quality_ref": None},
    }
    assert len(page["rows"]) == 20
    assert page["rows"][0] == dict(zip(_COLUMNS, (
        _SERVING_DAY, "Côte d'Ivoire 100%", 5, 1, Decimal("1.25"), Decimal("-0.25"), 3, Decimal("1.50"),
    )))
    following = catalog.simple_preview(*selection, masked_columns=[], offset=20, search="",
                                       sort_by="lines", descending=True)
    assert [row["country"] for row in page["rows"][-2:] + following["rows"][:2]] == [
        "Market 1", "Market 2", "Market 0", "Market 1",
    ]
    capped = catalog.preview(*selection, masked_columns=[], limit=1000)
    assert capped["limit"] == len(capped["rows"]) == 200
    assert capped["has_more"] and capped["limit_reached"]
    last = catalog.preview(*selection, masked_columns=[], limit=1000, offset=3236)
    assert len(last["rows"]) == 1 and last["rows"][0]["country"] == "Market 0"
    assert not last["has_more"] and last["limit_reached"]
    assert catalog.preview(*selection, masked_columns=[], offset=3237)["rows"] == []


def test_preview_filters_searches_and_sorts_with_visible_values(country):
    _, connection, queries = country
    catalog = CountryMartCatalog(connection, receipt=_RECEIPT)
    selection = _selection(catalog)
    page = catalog.preview(*selection, masked_columns=[], search="D'IVOIRE 100%",
                           filters={"business_date": "2011-01-01", "cancel_amount": "-0.25"})
    assert [row["country"] for row in page["rows"]] == ["Côte d'Ivoire 100%"]
    assert "D'IVOIRE 100%" not in queries[-1] and "-0.25" not in queries[-1]
    assert "LIMIT %s OFFSET %s" in queries[-1]
    assert catalog.preview(*selection, masked_columns=[], filters={"cancel_amount": "-0.250"})["rows"] == []
    assert catalog.preview(*selection, masked_columns=[], search="_")["rows"] == []
    descending = catalog.simple_preview(*selection, masked_columns=[], offset=0, search="",
                                        sort_by="country", descending=True)
    assert [row["country"] for row in descending["rows"]] == ["hidden Canada", "Côte d'Ivoire 100%"]
    masked = catalog.preview(*selection, masked_columns=["net_amount", "country"], limit=1, offset=1)
    assert masked["masked_columns"] == ["country", "net_amount"]
    assert len(masked["rows"]) == 1
    assert masked["rows"][0]["country"] is None and masked["rows"][0]["net_amount"] is None
    assert masked["rows"][0]["cancel_lines"] == 1  # A masked country cannot break the date tie.
    assert queries[-1].count('"country"') == queries[-1].count('"net_amount"') == 1  # NULL aliases only.
    assert not masked["has_more"] and not masked["limit_reached"]
    assert catalog.preview(*selection, masked_columns=["country"], search="hidden")["rows"] == []
    assert catalog.preview(*selection, masked_columns=["net_amount"], search="1.25")["rows"] == []
    visible_match = catalog.simple_preview(*selection, masked_columns=["country"], offset=0, search="1.25")
    assert [row["net_amount"] for row in visible_match["rows"]] == [Decimal("1.25")]
    assert catalog.preview(*selection, masked_columns=_COLUMNS, search="5")["rows"] == []
    assert catalog.preview(*selection, masked_columns=_COLUMNS, limit=1)["rows"] == [dict.fromkeys(_COLUMNS)]


def test_preview_rejects_denied_selections_and_options(country):
    _, connection, queries = country
    catalog = CountryMartCatalog(connection, receipt=_RECEIPT)
    selection = _selection(catalog)
    queries.clear()
    for binding, mart in ((selection[0], "daily_sales"), ("a" * 64, selection[1]), (None, selection[1])):
        assert catalog.preview(binding, mart, masked_columns=[]) == {"status": "missing"}
        assert catalog.simple_preview(binding, mart, masked_columns=[], offset=0, search="") == {"status": "missing"}
    for options, reason in (
        ({"sort_by": "country"}, "invalid_sort"),
        ({"sort_by": "version"}, "invalid_sort"),
        ({"descending": 1}, "invalid_sort"),
        ({"filters": {"country": "hidden Canada"}}, "invalid_filter"),
        ({"filters": {"version": "1"}}, "invalid_filter"),
        ({"filters": {"lines": 5}}, "invalid_filter"),
        ({"limit": 0}, "invalid_limit"),
        ({"offset": -1}, "invalid_request"),
        ({"search": "x" * 257}, "invalid_request"),
    ):
        with pytest.raises(CatalogRequestError, match=reason):
            catalog.preview(*selection, masked_columns=["country"], **options)
    with pytest.raises(CatalogRequestError, match="invalid_sort"):
        catalog.simple_preview(*selection, masked_columns=["country"], offset=0, search="", sort_by="country")
    with pytest.raises(CatalogRequestError, match="invalid_mask"):
        catalog.preview(*selection, masked_columns=["version"])
    assert queries == []


def test_preview_maps_database_errors_and_keeps_reader_idle(country):
    admin, connection, _ = country
    catalog = CountryMartCatalog(connection, receipt=_RECEIPT)
    selection = _selection(catalog)
    connection.execute("SET statement_timeout = '100ms'")
    connection.commit()
    with admin.transaction():
        admin.execute("LOCK TABLE gold_retail_slack.country_daily_rows IN ACCESS EXCLUSIVE MODE")
        assert catalog.preview(*selection, masked_columns=[]) == {"status": "unavailable", "reason": "timeout"}
    admin.execute("REVOKE SELECT ON gold_retail_slack.country_daily_sales FROM country_fixture_reader")
    assert catalog.preview(*selection, masked_columns=[]) == {"status": "unavailable", "reason": "permission_denied"}
    assert connection.info.transaction_status == psycopg.pq.TransactionStatus.IDLE


def test_preview_rejects_a_changed_serving_projection(country):
    admin, connection, _ = country
    catalog = CountryMartCatalog(connection, receipt=_RECEIPT)
    selection = _selection(catalog)
    admin.execute("ALTER VIEW gold_retail_slack.country_daily_sales RENAME COLUMN country TO market")
    assert catalog.preview(*selection, masked_columns=["country"]) == {
        "status": "unavailable", "reason": "serving_structure_mismatch",
    }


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
        assert first.preview(*selection, masked_columns=[]) == _HEAD_MISMATCH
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
