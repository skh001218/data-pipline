"""U4 contract and disposable engine tests. No project services or credentials."""
import ast
from contextlib import closing, contextmanager
from hashlib import sha256
import json
from pathlib import Path
import shutil
import subprocess
import time
from unittest.mock import MagicMock, Mock
from uuid import uuid4

import psycopg
import pytest

from db_explorer import clickhouse, postgres
from db_explorer.mart_catalog import BatchMartCatalog, RealtimeMartCatalog
from db_explorer.targets import Target
from generalization.b5_batch_store import POSTGRES_STAGE_DDL


_ROOT = Path(__file__).resolve().parents[1]
_MART = "daily_event_totals"
_NAMES = ["rt.events_1m", "rt.revenue_1m", "rt.active_users_5m", "rt.top_products_5m"]


def _canonical(document):
    return json.dumps(document, sort_keys=True, separators=(",", ":")).encode()


def _sha(body):
    return sha256(body).hexdigest()


def _ddl(module, name):
    # The worker imports Iceberg/Arrow even for its SQL constant. Read the actual
    # declaration without bringing those runtime dependencies into this test.
    path = _ROOT / "src" / "generalization" / f"{module}.py"
    for node in ast.parse(path.read_text()).body:
        if isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == name for target in node.targets
        ):
            return ast.literal_eval(node.value)
    pytest.fail(f"{name} missing from {module}")


def _docker(*args, check=True):
    return subprocess.run(["docker", *args], check=check, capture_output=True, text=True, timeout=30)


@contextmanager
def _container(image, port, *options):
    if shutil.which("docker") is None or _docker("image", "inspect", image, check=False).returncode:
        pytest.skip(f"Disposable fixture requires Docker and the locally cached {image} image")
    name = f"dbx-mart-{uuid4().hex}"
    _docker("run", "--detach", "--rm", "--pull=never", "--name", name,
            "--publish", f"127.0.0.1::{port}", "--memory=1g", "--cpus=2", *options, image)
    try:
        port_info = _docker("port", name, f"{port}/tcp").stdout.strip()
        yield name, int(port_info.rsplit(":", 1)[1])
    finally:
        _docker("stop", "--timeout", "1", name)


def _wait_for(command):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        if command().returncode == 0:
            return
        time.sleep(0.25)
    pytest.fail("Disposable DB did not start")


def _target(engine, port, db):
    return Target("mart", "Fixture", engine, "mart", "127.0.0.1", port, db, "disable")


def _pg_read_model():
    return (_ROOT / "src/generalization/b5_batch_runtime_config.json").read_bytes()


def _seed_refresh(admin, binding, run_id, committed_at, passed, *, publish=False, corrupt=False):
    context = {"dag_id": "batch_refresh", "run_id": run_id, "start": None,
               "end": None, "input_version": "fixture"}
    generation = _sha(_canonical(context))

    def stage(name, payload, parent=None, *, tamper=False):
        body = _canonical({"stage": name, "context": context, "parent": parent, "payload": payload})
        ref = _sha(body)
        stored = body.decode() + (" " if tamper else "")
        admin.execute("INSERT INTO b5_fixture.refresh_stage VALUES (%s, %s, %s, %s, %s)",
                      ("batch_refresh", run_id, name, ref, stored))
        return ref

    capture = stage("commit_bronze", {})
    silver = stage("refresh_silver", {"silver_run": run_id}, capture)
    candidate = stage("refresh_gold", {}, silver)
    quality = None
    if passed is not None:
        payload = {"passed": passed, "candidate_ref": candidate}
        if not passed:
            payload["reason"] = "projected_gold_mismatch"
        quality = stage("check_quality", payload, candidate, tamper=corrupt)
    published_at = committed_at if publish else None
    publish_ref = stage("publish", {"version": candidate}, quality) if publish else None
    admin.execute("INSERT INTO silver.b5_data_path_runs VALUES (%s, NULL, '{}', '{}', 'x', 'y')",
                  (run_id,))
    admin.execute("""
        INSERT INTO ctl.capture_run
        (binding_id, generation, bronze_ref, base_head, bronze_head, overlap_seconds, baseline_rows,
         added_rows, committed_at) VALUES (%s, %s, %s, '[]', '[]', 900, 0, 2, %s)
    """, (binding, generation, capture, committed_at))
    admin.execute("""
        INSERT INTO ctl.refresh_run VALUES
        (%s, %s, %s, %s, '["2026-12-01"]', 2, %s, %s, %s, %s, %s)
    """, (binding, generation, run_id, silver, candidate, quality, passed, publish_ref, published_at))
    return generation, candidate


@pytest.fixture(scope="module")
def pg_fixture():
    admin_password, reader_password = uuid4().hex, uuid4().hex
    with _container("postgres:18.7", 5432, "-e", f"POSTGRES_PASSWORD={admin_password}") as (name, port):
        _wait_for(lambda: _docker("exec", name, "pg_isready", "-h", "127.0.0.1", check=False))
        with psycopg.connect(host="127.0.0.1", port=port, dbname="postgres", user="postgres",
                             password=admin_password, autocommit=True) as admin:
            admin.execute("CREATE ROLE b5_stage_writer; CREATE SCHEMA b5_fixture")
            admin.execute(POSTGRES_STAGE_DDL)
            admin.execute(_ddl("b5_data_model", "SILVER_DDL"))
            admin.execute(_ddl("b5_batch_ctl", "CTL_DDL"))
            admin.execute("""
                CREATE TABLE b5_fixture.gold
                  (event_day date PRIMARY KEY, event_count bigint, amount_minor_sum bigint);
                INSERT INTO b5_fixture.gold VALUES ('2026-12-01', 42, 100), ('2026-12-02', 1, 89);
                REVOKE TEMP ON DATABASE postgres FROM PUBLIC;
                REVOKE CREATE ON SCHEMA public FROM PUBLIC;
                GRANT USAGE ON SCHEMA ctl, b5_fixture TO PUBLIC;
            """)
            admin.execute(psycopg.sql.SQL("CREATE ROLE mart_reader LOGIN PASSWORD {}").format(
                psycopg.sql.Literal(reader_password)
            ))
            admin.execute("GRANT SELECT ON ALL TABLES IN SCHEMA ctl, b5_fixture TO mart_reader")
            source = _canonical({"source_id": "rees46", "tables": {"b2.app_events": {}}})
            model = _pg_read_model()
            sql = b"SELECT 1 AS example\r\n-- approved UTF-8: \xc3\xa9\n"
            custom = _canonical({
                "source_id": "custom-source", "definitions": {"exclude": "cancelled"},
                "marts": [{"name": "custom-mart", "op": "custom", "sql_sha256": _sha(sql),
                           "approved_by": "reviewer", "approved_at": "2026-12-01T01:00:00+00:00"}],
            })
            for binding, source_id, table, config in (
                ("b5", "rees46", "b2.app_events", source),
                ("custom", "custom-source", "orders", custom),
            ):
                admin.execute("""
                    INSERT INTO ctl.source_registry
                    (binding_id, source_id, source_table, system_identifier, source_config_sha256,
                     model_config_sha256, input_version) VALUES (%s, %s, %s, 'test', %s, %s, 'fixture')
                """, (binding, source_id, table, _sha(config), _sha(model)))
            admin.execute("INSERT INTO ctl.mart_registry (binding_id, mart_id, operation, adapter_revision) "
                          "VALUES ('b5', %s, 'aggregate', %s), ('custom', 'custom-mart', 'custom', 'test')",
                          (_MART, _ddl("b5_batch_runtime", "REVISION")))
            generation, candidate = _seed_refresh(admin, "b5", "published", "2026-12-01T01:00:00Z",
                                                  True, publish=True)
            _seed_refresh(admin, "b5", "failed", "2026-12-02T01:00:00Z", False)
            _seed_refresh(admin, "custom", "corrupt", "2026-12-03T01:00:00Z", True, corrupt=True)
            admin.execute("UPDATE ctl.mart_registry SET published_generation = %s, published_version = %s "
                          "WHERE binding_id = 'b5'", (generation, candidate))
            admin.execute("UPDATE b5_fixture.refresh_head SET version = %s", (candidate,))
            target = _target("postgresql", port, "postgres")
            with closing(postgres.connect(target, "mart_reader", reader_password)) as reader:
                yield admin, BatchMartCatalog(reader), source, model, custom, sql


def test_batch_registry_overview_history_and_quality_match_direct_reads(pg_fixture):
    admin, catalog, *_ = pg_fixture
    registry = catalog.list_marts()
    expected = admin.execute(
        "SELECT m.binding_id, m.mart_id FROM ctl.mart_registry m "
        "JOIN ctl.source_registry s USING (binding_id) ORDER BY s.source_id, m.binding_id, m.mart_id"
    )
    assert [(m["binding_id"], m["mart_id"]) for m in registry["marts"]] == expected.fetchall()
    overview = catalog.overview("b5", _MART)
    version, published_at = admin.execute("""
        SELECT m.published_version, r.published_at FROM ctl.mart_registry m JOIN ctl.refresh_run r
        ON (r.binding_id, r.generation) = (m.binding_id, m.published_generation)
        WHERE m.binding_id = 'b5'
    """).fetchone()
    assert overview["mart"]["published_version"] == version
    assert overview["mart"]["published_at"] == published_at
    assert overview["mart"]["state"] == "failed_candidate"
    assert overview["mart"]["has_publication"] is True
    assert overview["row_count"] == {
        "status": "ok", "value": admin.execute("SELECT count(*) FROM b5_fixture.gold").fetchone()[0]
    }
    history = catalog.refresh_history("b5", _MART)
    assert [(row["silver_run"], row["quality_passed"], row["published_at"]) for row in history["runs"]] == (
        admin.execute("""
            SELECT r.silver_run, r.quality_passed, r.published_at
            FROM ctl.refresh_run r JOIN ctl.capture_run c USING (binding_id, generation)
            WHERE binding_id = 'b5' ORDER BY c.committed_at DESC
        """).fetchall()
    )
    assert catalog.refresh_history("b5", _MART, limit=1)["runs"] == history["runs"][:1]
    assert "processed_rows" in history["missing_fields"]
    quality = catalog.quality("b5", _MART)["runs"]
    assert quality[0]["recorded_reason"] == "projected_gold_mismatch"
    assert quality[0]["missing_fields"] == ("individual_checks",)
    assert quality[1]["passed"] is True
    bad_receipt = catalog.quality("custom", "custom-mart")["runs"][0]
    assert bad_receipt["passed"] is True
    assert bad_receipt["reason"] == "quality_receipt_integrity"


def test_batch_definitions_require_matching_config_and_verbatim_approved_sql(pg_fixture):
    _, catalog, source, model, custom, sql = pg_fixture
    method = catalog.method("b5", _MART, source_config=source, model_config=model)
    pinned = json.loads(model)
    assert method["definition"] == pinned["marts"][0]
    assert method["definitions"] == pinned["definitions"]
    assert method["origin"] == "model_config"
    assert catalog.method("b5", _MART, source_config=source)["reason"] == "config_missing"
    assert catalog.method("b5", _MART, source_config=source, model_config=model + b" ")["reason"] == (
        "config_digest_mismatch"
    )
    method = catalog.method("custom", "custom-mart", source_config=custom, approved_sql=sql)
    assert method["sql"].encode() == sql
    assert method["sql_sha256"] == _sha(sql)
    assert method["definition"]["approved_by"] == "reviewer"
    assert method["missing_fields"] == ("request_text", "confirmation_number")
    for config, statement, expected in (
        (None, sql, "config_missing"),
        (custom + b" ", sql, "config_digest_mismatch"),
        (custom, None, "approved_sql_missing"),
        (custom, sql.replace(b"\r\n", b"\n"), "approved_sql_digest_mismatch"),
    ):
        result = catalog.method("custom", "custom-mart", source_config=config, approved_sql=statement)
        assert result == {"status": "unavailable", "reason": expected}


def test_batch_distinguishes_missing_empty_and_unavailable(pg_fixture):
    admin, catalog, *_ = pg_fixture
    assert catalog.overview("b5", "' OR '1'='1") == {"status": "missing"}
    assert catalog.refresh_history("b5", "absent") == {"status": "missing"}
    assert catalog.overview("custom", "custom-mart")["row_count"] == {
        "status": "missing", "reason": "unpublished"
    }
    admin.execute("REVOKE SELECT ON b5_fixture.gold, b5_fixture.refresh_stage FROM mart_reader")
    try:
        assert catalog.overview("b5", _MART)["row_count"] == {
            "status": "unavailable", "reason": "permission_denied"
        }
        quality = catalog.quality("b5", _MART)["runs"][0]
        assert (quality["passed"], quality["status"], quality["reason"]) == (False, "unavailable", "permission_denied")
    finally:
        admin.execute("GRANT SELECT ON b5_fixture.gold, b5_fixture.refresh_stage TO mart_reader")

    admin.execute("INSERT INTO ctl.mart_registry (binding_id, mart_id, operation, adapter_revision) "
                  "VALUES ('b5', 'sibling', 'aggregate', 'test')")
    try:
        history = catalog.refresh_history("b5", _MART)
        assert history["scope"] == "published_head_only"
        assert [run["silver_run"] for run in history["runs"]] == ["published"]
        assert catalog.refresh_history("b5", "sibling")["runs"] == []
    finally:
        admin.execute("DELETE FROM ctl.mart_registry WHERE binding_id = 'b5' AND mart_id = 'sibling'")
    admin.execute("UPDATE b5_fixture.refresh_head SET version = 'mismatched'")
    try:
        assert catalog.overview("b5", _MART)["row_count"]["reason"] == "publication_head_mismatch"
    finally:
        admin.execute("UPDATE b5_fixture.refresh_head SET version = "
                      "(SELECT published_version FROM ctl.mart_registry WHERE binding_id = 'b5')")


def test_batch_unavailable_is_sanitized_and_history_limit_checked_without_query():
    connection = MagicMock(spec=psycopg.Connection)
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.execute.side_effect = psycopg.errors.UndefinedTable("sensitive diagnostic")
    catalog = BatchMartCatalog(connection)
    for limit in (0, True, 101, "1"):
        with pytest.raises(ValueError):
            catalog.refresh_history("b5", _MART, limit=limit)
    cursor.execute.assert_not_called()
    assert catalog.list_marts() == {"status": "unavailable", "reason": "schema_unavailable"}


def test_realtime_fixed_names_and_distinct_availability_contract():
    client = Mock(spec=clickhouse.ClickHouseClient)
    assert RealtimeMartCatalog(client, installed=False).list_marts() == {
        "status": "not_installed", "marts": []
    }
    assert RealtimeMartCatalog(client, installed=False).latest_windows(_NAMES[0]) == {
        "status": "not_installed"
    }
    installed = RealtimeMartCatalog(None, installed=True)
    assert installed.list_marts() == {
        "status": "unavailable", "reason": "connection_unavailable", "marts": _NAMES
    }
    assert installed.latest_windows(_NAMES[0])["reason"] == "connection_unavailable"
    catalog = RealtimeMartCatalog(client, installed=True)
    assert catalog.list_marts() == {"status": "ok", "marts": _NAMES}
    assert catalog.latest_windows("rt.window_revisions")["reason"] == "unknown_mart"
    assert catalog.latest_windows("rt.events_1m; SELECT 1")["reason"] == "unknown_mart"
    client._request.assert_not_called()
    client._request.return_value = []
    for name in _NAMES:
        empty = catalog.latest_windows(name)
        assert empty["status"] == "missing"
        assert empty["latest_window_start"] is empty["provisional"] is empty["final"] is None
        assert f"FROM {name}\n" in client._request.call_args.args[0]
    client._request.side_effect = clickhouse.ClickHouseConnectionError("private diagnostic")
    assert catalog.latest_windows(_NAMES[0]) == {"status": "unavailable", "reason": "query_failed"}


@pytest.mark.parametrize("rows", [
    [["1", "2", "invalid", "3", "job"]],
    [[True, 2, "final", 3, "job"]],
    [["1", "2", "final", "3", "job"]] * 2,
])
def test_realtime_rejects_invalid_windows(rows):
    client = Mock(spec=clickhouse.ClickHouseClient)
    client._request.return_value = rows
    assert RealtimeMartCatalog(client, installed=True).latest_windows(_NAMES[0]) == {
        "status": "unavailable", "reason": "invalid_window_data"
    }


@pytest.mark.parametrize(("source", "statement", "status", "reason"), [
    (b'{"source_id":"source","marts":[]}', None, "missing", "mart_definition_missing"),
    (b'{"source_id":"different","marts":[]}', None, "unavailable", "config_source_mismatch"),
    (b'{"source_id":"source","source_id":"source"}', None, "unavailable", "invalid_config"),
    (b'{"source_id":"source","marts":[{"name":"mart","op":"aggregate"}]}', None,
     "unavailable", "definition_binding_mismatch"),
    (b'{"source_id":"source","marts":[{"name":"mart","op":"custom"}]}', b"SELECT 1",
     "unavailable", "approval_metadata_missing"),
])
def test_batch_definition_rejects_incomplete_or_mismatched_metadata(source, statement, status, reason):
    connection = MagicMock(spec=psycopg.Connection)
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchall.return_value = [{
        "binding_id": "binding", "source_id": "source", "source_table": "table",
        "mart_id": "mart", "operation": "custom", "adapter_revision": "fixture",
        "source_config_sha256": _sha(source), "latest_quality_passed": None,
        "has_candidate": False, "published_version": None,
    }]
    catalog = BatchMartCatalog(connection)
    assert catalog.method("binding", "mart", source_config=source, approved_sql=statement) == {
        "status": status, "reason": reason
    }
    cursor.execute.assert_called_once()


def test_realtime_matches_direct_view_reads_through_admitted_client():
    password, reader = uuid4().hex, uuid4().hex
    with _container(
        "clickhouse/clickhouse-server:25.3", 8123, "-e", "CLICKHOUSE_USER=fixture_admin",
        "-e", f"CLICKHOUSE_PASSWORD={password}", "-e", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1",
    ) as (name, port):
        def admin(query, *, check=True):
            return _docker("exec", name, "clickhouse-client", "--user", "fixture_admin",
                           "--password", password, "--multiquery", "--query", query, check=check)

        _wait_for(lambda: admin("SELECT 1", check=False))
        admin((_ROOT / "realtime/clickhouse.sql").read_text() + f"""
            CREATE USER fixture_reader IDENTIFIED WITH sha256_password BY '{reader}' SETTINGS readonly=2;
            GRANT SELECT ON rt.* TO fixture_reader;
            CREATE VIEW rt.unregistered AS SELECT 1;
            INSERT INTO rt.window_revisions VALUES
            ('events_1m', 60000, 120000, 'view', 1, '{{}}', 'provisional', 120000, 'old'),
            ('events_1m', 60000, 120000, 'view', 2, '{{}}', 'final', 180000, 'close'),
            ('events_1m', 120000, 180000, 'view', 3, '{{}}', 'provisional', 180000, 'stream'),
            ('events_1m', 120000, 180000, 'purchase', 4, '{{}}', 'final', 240000, 'close'),
            ('revenue_1m', 180000, 240000, 'books', 5, '{{}}', 'provisional', 240001, 'stream');
        """)
        with closing(clickhouse.connect(_target("clickhouse", port, "rt"), "fixture_reader", reader)) as client:
            catalog = RealtimeMartCatalog(client, installed=True)
            assert catalog.list_marts()["marts"] == _NAMES
            for mart in _NAMES:
                observed = catalog.latest_windows(mart)
                raw = admin(f"""
                    SELECT window_start, window_end, status, updated_at, job_version
                    FROM {mart} ORDER BY window_start DESC, updated_at DESC FORMAT JSONEachRow
                """).stdout.splitlines()
                expected = {}
                for line in raw:
                    record = json.loads(line)
                    for key in ("window_start", "window_end", "updated_at"):
                        record[key] = int(record[key])
                    expected.setdefault(record["status"], record)
                assert observed["provisional"] == expected.get("provisional")
                assert observed["final"] == expected.get("final")
                assert observed["latest_window_start"] == max(
                    (entry["window_start"] for entry in expected.values()), default=None
                )
                assert observed["status"] == ("ok" if raw else "missing")
            events = catalog.latest_windows(_NAMES[0])
            assert [window["status"] for window in events["latest"]] == ["final", "provisional"]
            assert catalog.latest_windows(_NAMES[3])["rules"]["ranking"] == (
                "purchase_count DESC", "product_id ASC"
            )
