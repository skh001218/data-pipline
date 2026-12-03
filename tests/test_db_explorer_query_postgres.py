"""F-16 execution tests on an owned, disposable, socket-only PostgreSQL fixture."""

from time import monotonic

import psycopg
from psycopg.pq import TransactionStatus
import pytest

from db_explorer.mart_catalog import B5_SERVING_RELATION
from db_explorer.query_postgres import run_query
from db_explorer.select_policy import parse_select
from generalization.b5_batch_store import POSTGRES_STAGE_DDL
from test_db_explorer_mart_catalog import _MART, _ddl, _pg_read_model, _seed_refresh, _sha
from test_db_explorer_pg_catalog import server  # noqa: F401


_MASKS = {B5_SERVING_RELATION: {"amount_minor_sum"}}
_SELECT = "select * from b5_fixture.gold order by event_day"
_COUNT = "SELECT count(*) AS total FROM b5_fixture.gold"


@pytest.fixture
def published(server):
    admin, _ = server
    admin.execute("CREATE ROLE b5_stage_writer; CREATE SCHEMA b5_fixture")
    admin.execute(POSTGRES_STAGE_DDL)
    admin.execute(_ddl("b5_data_model", "SILVER_DDL"))
    admin.execute(_ddl("b5_batch_ctl", "CTL_DDL"))
    admin.execute("""
        CREATE TABLE b5_fixture.gold
            (event_day date PRIMARY KEY, event_count bigint, amount_minor_sum bigint);
        INSERT INTO b5_fixture.gold
            SELECT DATE '2026-01-01' + n, n, 97979797
            FROM generate_series(1, 1005) AS g(n);
    """)
    admin.execute("""
        INSERT INTO ctl.source_registry
            (binding_id, source_id, source_table, system_identifier, source_config_sha256,
             model_config_sha256, input_version)
            VALUES ('b5', 'rees46', 'b2.app_events', 'test', 'test', %s, 'fixture')
    """, (_sha(_pg_read_model()),))
    admin.execute("INSERT INTO ctl.mart_registry VALUES ('b5', %s, 'aggregate', %s)",
                  (_MART, _ddl("b5_batch_runtime", "REVISION")))
    generation, candidate = _seed_refresh(admin, "b5", "published", "2026-12-01T01:00:00Z",
                                          True, publish=True)
    admin.execute("UPDATE ctl.mart_registry SET published_generation = %s, published_version = %s",
                  (generation, candidate))
    admin.execute("UPDATE b5_fixture.refresh_head SET version = %s", (candidate,))
    admin.execute("""
        GRANT USAGE ON SCHEMA ctl, b5_fixture TO catalog_reader;
        GRANT SELECT ON ALL TABLES IN SCHEMA ctl, b5_fixture TO catalog_reader;
    """)
    try:
        yield server
    finally:
        admin.execute("""
            DROP SCHEMA ctl, silver, b5_fixture CASCADE;
            DROP FOREIGN DATA WRAPPER IF EXISTS query_fixture_fdw CASCADE;
            DROP ROLE b5_stage_writer;
        """)


@pytest.fixture
def connection(published):
    _, params = published
    with psycopg.connect(**params, user="catalog_reader", autocommit=True) as conn:
        yield conn


def _assert_outcome(result, status, reason):
    assert set(result) == {"status", "columns", "rows", "elapsedMs", "limitReached", "reason"}
    assert (result["status"], result["reason"]) == (status, reason)
    assert type(result["elapsedMs"]) is int and result["elapsedMs"] >= 0
    if status != "success":
        assert (result["columns"], result["rows"], result["limitReached"]) == ([], [], False)


def test_canonical_read_uses_locked_read_only_transaction_and_excludes_masks(published):
    admin, params = published
    canonical = parse_select(_SELECT, {B5_SERVING_RELATION: ("event_day", "event_count")}).sql
    executed = []

    class RecordingCursor(psycopg.Cursor):
        def execute(self, query, params=None, **options):
            executed.append(query)
            if query == canonical:
                super().execute("SHOW transaction_read_only")
                assert self.fetchone() == ("on",)
                super().execute("SHOW transaction_isolation")
                assert self.fetchone() == ("repeatable read",)
                super().execute("""
                    SELECT count(*) FROM pg_locks
                    WHERE pid = pg_backend_pid() AND mode = 'AccessShareLock' AND granted
                      AND relation IN ('b5_fixture.gold'::regclass, 'b5_fixture.refresh_head'::regclass,
                          'ctl.source_registry'::regclass, 'ctl.mart_registry'::regclass,
                          'ctl.refresh_run'::regclass)
                """)
                assert self.fetchone() == (5,)
            return super().execute(query, params, **options)

    with psycopg.connect(**params, user="catalog_reader", cursor_factory=RecordingCursor) as conn:
        result = run_query(conn, _SELECT, masks=_MASKS)
        assert conn.info.transaction_status == TransactionStatus.IDLE
    _assert_outcome(result, "success", None)
    assert result["columns"] == ["event_day", "event_count"]
    assert result["limitReached"] is True
    assert _SELECT not in executed and executed.count(canonical) == 1
    assert all("amount_minor_sum" not in statement for statement in executed)
    expected = admin.execute("SELECT event_day, event_count FROM ONLY b5_fixture.gold "
                             "ORDER BY event_day LIMIT 1000").fetchall()
    assert result["rows"] == [[day.isoformat(), count] for day, count in expected]
    assert len(result["rows"]) == 1000


@pytest.mark.parametrize(("suffix", "length", "capped"), [
    ("LIMIT 0", 0, False), ("LIMIT 2", 2, False), ("LIMIT 5000", 1000, True),
    ("", 1000, True),
])
def test_limits_and_count_match_database(connection, published, suffix, length, capped):
    admin, _ = published
    counted = run_query(connection, _COUNT, masks={B5_SERVING_RELATION: {
        "event_day", "event_count", "amount_minor_sum",
    }})
    _assert_outcome(counted, "success", None)
    assert counted["columns"] == ["total"]
    assert counted["rows"] == [[admin.execute("SELECT count(*) FROM b5_fixture.gold").fetchone()[0]]]
    assert counted["limitReached"] is False
    result = run_query(connection, f"{_SELECT} {suffix}", masks=_MASKS)
    _assert_outcome(result, "success", None)
    assert (len(result["rows"]), result["limitReached"]) == (length, capped)


@pytest.mark.parametrize(("query", "reason"), [
    ("SELECT amount_minor_sum FROM b5_fixture.gold", "column"),
    ("SELECT count(amount_minor_sum) FROM b5_fixture.gold", "column"),
    ("SELECT event_day FROM b5_fixture.gold ORDER BY amount_minor_sum", "column"),
    ("SELECT event_day FROM b5_fixture.gold WHERE amount_minor_sum > 0", "column"),
    ("SELECT event_day FROM b5_fixture.gold GROUP BY amount_minor_sum", "column"),
    ("SELECT * FROM b5_fixture.refresh_head", "relation"),
    ('SELECT * FROM "Other".snapshot', "relation"),
    ("UPDATE b5_fixture.gold SET event_count = -1", "syntax"),
    ("SELECT event_day FROM b5_fixture.gold; DELETE FROM b5_fixture.gold", "syntax"),
])
def test_static_rejections_do_not_touch_the_connection(query, reason):
    _assert_outcome(run_query(None, query, masks=_MASKS), "rejected", reason)


@pytest.mark.parametrize("masks", [None, {B5_SERVING_RELATION: "amount_minor_sum"},
                                   {B5_SERVING_RELATION: {"unknown"}}])
def test_invalid_masks_fail_closed(masks):
    _assert_outcome(run_query(None, _SELECT, masks=masks), "rejected", "invalid_mask")


@pytest.mark.parametrize(("change", "reason"), [
    ("ALTER TABLE b5_fixture.gold RENAME TO old_gold;"
     "CREATE VIEW b5_fixture.gold AS SELECT event_day, amount_minor_sum AS event_count, "
     "amount_minor_sum FROM b5_fixture.old_gold;"
     "GRANT SELECT ON b5_fixture.gold TO catalog_reader", "relation"),
    ("ALTER TABLE b5_fixture.gold RENAME TO old_gold;"
     "CREATE TABLE b5_fixture.gold (event_day date, event_count bigint, amount_minor_sum bigint) "
     "PARTITION BY RANGE (event_day);"
     "GRANT SELECT ON b5_fixture.gold TO catalog_reader", "relation"),
    ("ALTER TABLE b5_fixture.gold RENAME TO old_gold;"
     "CREATE FOREIGN DATA WRAPPER query_fixture_fdw;"
     "CREATE SERVER query_fixture_server FOREIGN DATA WRAPPER query_fixture_fdw;"
     "CREATE FOREIGN TABLE b5_fixture.gold (event_day date, event_count bigint, "
     "amount_minor_sum bigint) SERVER query_fixture_server;"
     "GRANT SELECT ON b5_fixture.gold TO catalog_reader", "relation"),
    ("ALTER TABLE b5_fixture.gold ENABLE ROW LEVEL SECURITY", "relation"),
    ("ALTER TABLE b5_fixture.gold FORCE ROW LEVEL SECURITY", "relation"),
    ("ALTER TABLE b5_fixture.gold SET UNLOGGED", "relation"),
    ("CREATE TABLE b5_fixture.other () INHERITS (b5_fixture.gold)", "relation"),
    ("CREATE TABLE b5_fixture.other (event_day date, event_count bigint, amount_minor_sum bigint);"
     "ALTER TABLE b5_fixture.gold INHERIT b5_fixture.other", "relation"),
    ("CREATE DOMAIN b5_fixture.private_count AS bigint;"
     "ALTER TABLE b5_fixture.gold ALTER COLUMN amount_minor_sum TYPE b5_fixture.private_count", "relation"),
    ("ALTER TABLE ctl.source_registry ALTER COLUMN source_id TYPE text COLLATE pg_catalog.\"C\"", "relation"),
    ("CREATE INDEX on b5_fixture.gold ((event_count + 1))", "relation"),
    ("CREATE INDEX on b5_fixture.gold USING hash (event_count)", "relation"),
    ("CREATE INDEX on b5_fixture.gold (event_day) WHERE event_count > 0", "relation"),
    ("CREATE STATISTICS b5_fixture.extra_stats ON (event_count + 1) FROM b5_fixture.gold", "relation"),
    ("CREATE FUNCTION b5_fixture.fixture_compare(bigint, date) RETURNS boolean "
     "LANGUAGE sql RETURN $1 > 0 AND $2 IS NOT NULL;"
     "CREATE OPERATOR pg_catalog.= (LEFTARG = bigint, RIGHTARG = date, "
     "FUNCTION = b5_fixture.fixture_compare)", "relation"),
    ("CREATE RULE unsafe_rule AS ON INSERT TO b5_fixture.gold DO INSTEAD NOTHING", "relation"),
    ("ALTER TABLE b5_fixture.gold ADD COLUMN extra text", "relation"),
    ("GRANT INSERT (event_count) ON b5_fixture.gold TO catalog_reader", "permission_denied"),
    ("REVOKE SELECT ON b5_fixture.gold FROM catalog_reader", "permission_denied"),
    ("GRANT CREATE ON SCHEMA b5_fixture TO PUBLIC", "relation"),
    ("UPDATE ctl.source_registry SET model_config_sha256 = 'mismatch'", "relation"),
    ("UPDATE ctl.mart_registry SET published_generation = NULL, published_version = NULL", "relation"),
    ("UPDATE ctl.refresh_run SET quality_passed = false", "relation"),
    ("UPDATE ctl.refresh_run SET published_at = NULL", "relation"),
    ("UPDATE b5_fixture.refresh_head SET version = 'mismatch'", "relation"),
])
def test_catalog_and_publication_fail_closed(connection, published, change, reason):
    admin, _ = published
    admin.execute(change)
    _assert_outcome(run_query(connection, _SELECT, masks=_MASKS), "rejected", reason)


@pytest.mark.parametrize("table", ["b5_fixture.gold", "ctl.mart_registry"])
def test_server_timeout_on_held_lock_and_connection_recovery(published, table):
    admin, params = published
    sqlstates = []

    class TimeoutCursor(psycopg.Cursor):
        def execute(self, query, params=None, **options):
            try:
                return super().execute(query, params, **options)
            except psycopg.errors.QueryCanceled as error:
                sqlstates.append(error.sqlstate)
                raise

    with psycopg.connect(**params, user="catalog_reader", autocommit=True,
                         cursor_factory=TimeoutCursor) as conn:
        with admin.transaction():
            admin.execute(f"LOCK TABLE ONLY {table} IN ACCESS EXCLUSIVE MODE")
            start = monotonic()
            result = run_query(conn, _COUNT, masks=_MASKS, timeout_ms=150)
            elapsed = monotonic() - start
        _assert_outcome(result, "timeout", "timeout")
        assert sqlstates == ["57014"]
        assert 0.10 <= elapsed < 2
        assert conn.info.transaction_status == TransactionStatus.IDLE
        assert conn.execute("SHOW statement_timeout").fetchone() == ("0",)
        recovered = run_query(conn, _COUNT, masks=_MASKS)
        _assert_outcome(recovered, "success", None)
        assert recovered["rows"] == [[1005]]


def test_query_errors_are_sanitized_and_connection_recovers(connection):
    raw = "SELECT event_day FROM b5_fixture.gold WHERE event_day = 'fixture-private-diagnostic'"
    result = run_query(connection, raw, masks=_MASKS)
    _assert_outcome(result, "error", "query_failed")
    assert "fixture-private-diagnostic" not in repr(result)
    assert connection.info.transaction_status == TransactionStatus.IDLE
    _assert_outcome(run_query(connection, _COUNT, masks=_MASKS), "success", None)


def test_publication_and_canonical_cte_read_share_a_snapshot(published):
    admin, params = published
    request = (
        "WITH sample AS (SELECT event_count FROM b5_fixture.gold WHERE event_count > 1000) "
        "SELECT count(*) AS total FROM sample"
    )
    canonical = parse_select(request, {B5_SERVING_RELATION: ("event_day", "event_count")}).sql

    class PublicationCursor(psycopg.Cursor):
        def execute(self, query, params=None, **options):
            if query == canonical:
                with admin.transaction():
                    admin.execute("DELETE FROM b5_fixture.gold WHERE event_count > 1000")
                    admin.execute("UPDATE b5_fixture.refresh_head SET version = 'new-head'")
            return super().execute(query, params, **options)

    with psycopg.connect(**params, user="catalog_reader", cursor_factory=PublicationCursor) as conn:
        result = run_query(conn, request, masks=_MASKS)
        _assert_outcome(result, "success", None)
        assert result["rows"] == [[5]]
        _assert_outcome(run_query(conn, request, masks=_MASKS), "rejected", "relation")


def test_busy_transaction_is_left_alone(connection):
    with connection.transaction():
        _assert_outcome(run_query(connection, _COUNT, masks=_MASKS), "error", "connection_unavailable")
        assert connection.execute("SELECT 1").fetchone() == (1,)


@pytest.mark.parametrize("timeout_ms", [False, 0, -1, 10_001, 1.5])
def test_invalid_timeout_is_rejected_before_touching_connection(timeout_ms):
    _assert_outcome(run_query(None, _COUNT, masks=_MASKS, timeout_ms=timeout_ms),
                    "rejected", "invalid_timeout")
