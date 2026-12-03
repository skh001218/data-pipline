from contextlib import closing
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import shutil
import subprocess
from threading import Thread
from time import monotonic, sleep
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

import pytest

from db_explorer import clickhouse
from db_explorer.query_clickhouse import run_query
from db_explorer.targets import TargetRegistry


_IMAGE = "clickhouse/clickhouse-server:25.3"
_DDL = Path(__file__).resolve().parents[1] / "realtime" / "clickhouse.sql"
_EVENTS = ("rt", "events_1m")
_SELECT = "SELECT revision FROM rt.events_1m"
_MAX_UINT = "18446744073709551615"


def _target(port):
    return TargetRegistry([{
        "id": "realtime", "name": "Realtime", "tab": "mart", "engine": "clickhouse",
        "host": "127.0.0.1", "port": port, "database": "rt", "tls": "disable",
    }]).resolve("realtime")


def _assert_failure(result, status, reason):
    assert result == {
        "status": status, "reason": reason, "columns": [], "rows": [],
        "elapsedMs": result["elapsedMs"], "limitReached": False,
    }
    assert type(result["elapsedMs"]) is int and result["elapsedMs"] >= 0


class _HTTPFixture(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        statement = self.rfile.read(int(self.headers["Content-Length"])).decode()
        self.server.requests.append((self.path, statement))
        if statement.startswith("SELECT currentUser()"):
            rows = [["reader", "rt", *(self.server.settings[name] for name in clickhouse._SETTING_NAMES)]]
        elif statement.startswith(("SHOW GRANTS", "SELECT with_admin_option")):
            rows = []
        else:
            self.server.respond(self)
            return
        self.reply({"data": rows, "rows": len(rows)})

    def reply(self, document, *, status=200, code=None, chunk_delay=0):
        body = json.dumps(document).encode() if not isinstance(document, bytes) else document
        self.send_response(status)
        self.send_header("X-ClickHouse-Format", "JSONCompact")
        if code is not None:
            self.send_header("X-ClickHouse-Exception-Code", code)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if chunk_delay:
            try:
                for byte in body:
                    self.wfile.write(bytes([byte]))
                    sleep(chunk_delay)
            except OSError:
                pass
        else:
            self.wfile.write(body)


@pytest.fixture
def http_reader():
    with ThreadingHTTPServer(("127.0.0.1", 0), _HTTPFixture) as server:
        server.requests = []
        server.settings = {
            "readonly": "2", **{key: str(value) for key, value in clickhouse._LIMITS.items()},
            **clickhouse._OVERFLOW_MODES, "max_execution_time": "2.5", "max_result_rows": "3",
        }
        worker = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        worker.start()
        try:
            with closing(clickhouse.connect(_target(server.server_port), "reader", "fixture")) as client:
                server.requests.clear()
                yield client, server
        finally:
            server.shutdown()
            worker.join()


def _document(values, name="revision", kind="UInt64"):
    return {"meta": [{"name": name, "type": kind}], "data": [[value] for value in values],
            "rows": len(values)}


def test_canonical_post_uses_admitted_settings_and_restores_fixed_reads(http_reader):
    client, server = http_reader
    server.respond = lambda handler: handler.reply(_document([0, 9007199254740993, _MAX_UINT]))
    raw = "\n select revision from rt.events_1m WHERE window_start>=00042 and revision<>0001 LIMIT 0020 ;\n"
    result = run_query(client, raw, masks={}, timeout_ms=400)
    assert result["status"] == "success"
    assert result["columns"] == ["revision"]
    assert result["rows"] == [["0"], ["9007199254740993"], [_MAX_UINT]]
    assert result["limitReached"] is True
    [(path, statement)] = server.requests
    assert statement == (
        "SELECT revision FROM rt.events_1m WHERE window_start >= CAST(42 AS UInt64)"
        " AND revision != CAST(1 AS UInt64) LIMIT 3 FORMAT JSONCompact"
    )
    params = parse_qs(urlsplit(path).query)
    assert params == {key: [value] for key, value in {
        "database": "rt", "wait_end_of_query": "1", **server.settings,
    }.items()}
    assert client._connection.timeout == 10
    assert client._request("SELECT 42") == [[0], [9007199254740993], [_MAX_UINT]]
    assert server.requests[-1] == (path, "SELECT 42 FORMAT JSONCompact")


@pytest.mark.parametrize(("statement", "reason"), [
    ("SHOW TABLES FROM rt", "syntax"),
    ("INSERT INTO rt.events_1m VALUES (1)", "syntax"),
    ("SELECT revision FROM rt.events_1m; SELECT revision FROM rt.events_1m", "syntax"),
    ("SELECT revision FROM rt.events_1m -- comment", "syntax"),
    ("SELECT revision FROM rt.events_1m FORMAT JSON", "syntax"),
    ("SELECT revision FROM rt.events_1m SETTINGS readonly=0", "syntax"),
    ("SELECT revision FROM rt.events_1m WHERE revision=1 OR revision=2", "syntax"),
    ("SELECT revision FROM rt.events_1m WHERE revision=1e1", "syntax"),
    ("SELECT revision FROM rt.events_1m WHERE revision=-1", "syntax"),
    ("SELECT revision FROM rt.events_1m WHERE revision=18446744073709551616", "syntax"),
    ("SELECT revision FROM rt.events_1m LIMIT 18446744073709551616", "syntax"),
    ("SELECT revision FROM rt.events_1m LIMIT 1, 2", "syntax"),
    ("SELECT revision FROM rt.events_1m LIMIT 1 BY status", "syntax"),
    ("SELECT revision FROM rt.events_1m AS other", "syntax"),
    ("SELECT revision FROM (SELECT revision FROM rt.events_1m)", "syntax"),
    ("SELECT revision FROM rt.events_1m JOIN rt.revenue_1m USING (revision)", "syntax"),
    ('SELECT revision FROM "rt"."events_1m', "syntax"),
    ("SELECT revision FROM rt.window_revisions", "relation"),
    ("SELECT revision FROM rt.EVENTS_1M", "relation"),
    ("SELECT revision FROM other.events_1m", "relation"),
    ("SELECT revision FROM events_1m", "syntax"),
    ("SELECT unknown FROM rt.events_1m", "column"),
    ("SELECT revision, revision FROM rt.events_1m", "column"),
    ("SELECT result FROM rt.events_1m", "column"),
    ("SELECT revision FROM rt.events_1m WHERE window_start=1", "column"),
    ("SELECT revision FROM rt.events_1m WHERE status=1", "column"),
])
def test_rejections_never_send_a_request(http_reader, statement, reason):
    client, server = http_reader
    _assert_failure(run_query(client, statement, masks={_EVENTS: {"result", "window_start"}}),
                    "rejected", reason)
    assert server.requests == []


def test_invalid_masks_timeouts_and_unadmitted_handle_send_nothing(http_reader):
    client, server = http_reader
    for masks in (None, {"rt.events_1m": {"revision"}}, {_EVENTS: "revision"}, {_EVENTS: {"unknown"}}):
        _assert_failure(run_query(client, _SELECT, masks=masks), "rejected", "invalid_mask")
    all_columns = {"window_start", "window_end", "dimension", "revision", "result", "status",
                   "updated_at", "job_version"}
    _assert_failure(run_query(client, "SELECT * FROM rt.events_1m", masks={_EVENTS: all_columns}),
                    "rejected", "column")
    for timeout in (None, True, 0, 10001, 42.5):
        _assert_failure(run_query(client, _SELECT, masks={}, timeout_ms=timeout),
                        "rejected", "invalid_timeout")
    unadmitted = clickhouse.ClickHouseClient(_target(server.server_port), client._connection, "fixture")
    _assert_failure(run_query(unadmitted, _SELECT, masks={}), "error", "query_failed")
    assert server.requests == []


@pytest.mark.parametrize("failure", [
    "server_timeout", "slow_body", "server_error", "oversized", "too_many_rows",
    "wrong_type", "wrong_width", "nested", "uint_overflow", "invalid_unicode", "invalid_json",
])
def test_safe_failure_envelopes(http_reader, caplog, failure):
    client, server = http_reader
    private = "fixture diagnostic"
    serve = {
        "server_timeout": lambda h: h.reply(private.encode(), status=500, code="159"),
        "server_error": lambda h: h.reply(private.encode(), status=500, code="241"),
        "slow_body": lambda h: h.reply(_document([_MAX_UINT]), chunk_delay=0.015),
        "oversized": lambda h: h.reply(b" " * (clickhouse._RESPONSE_BYTES + 1)),
        "too_many_rows": lambda h: h.reply(_document([1, 2, 3, 4])),
        "wrong_type": lambda h: h.reply(_document([1], kind="Int64")),
        "wrong_width": lambda h: h.reply({**_document([1]), "data": [[1, private]]}),
        "nested": lambda h: h.reply(_document([{"diagnostic": private}], name="result", kind="String")),
        "uint_overflow": lambda h: h.reply(_document([2**64])),
        "invalid_unicode": lambda h: h.reply(_document(["\ud800"], name="result", kind="String")),
        "invalid_json": lambda h: h.reply(private.encode()),
    }
    server.respond = serve[failure]
    statement = _SELECT if failure not in ("nested", "invalid_unicode") else "SELECT result FROM rt.events_1m"
    result = run_query(client, statement, masks={}, timeout_ms=150 if failure == "slow_body" else 2000)
    if failure in ("server_timeout", "slow_body"):
        _assert_failure(result, "timeout", "timeout")
        assert result["elapsedMs"] < 1000
    else:
        _assert_failure(result, "error", "query_failed")
    assert len(server.requests) == 1
    assert private not in caplog.text


@pytest.fixture(scope="module")
def owned_clickhouse(request):
    if shutil.which("docker") is None:
        pytest.skip("Docker is required for the isolated ClickHouse fixture")

    def docker(*args, check=True, input=None):
        return subprocess.run(
            ("docker", "--host", "unix:///var/run/docker.sock", *args),
            check=check, input=input, capture_output=True, text=True, timeout=30,
        )

    if docker("image", "inspect", _IMAGE, check=False).returncode:
        pytest.skip("The local Docker daemon or cached ClickHouse 25.3 image is unavailable")
    name = f"dbx-ch-query-{uuid4().hex}"
    admin_password, reader_password = uuid4().hex, uuid4().hex
    slow_view = getattr(request, "param", False)
    docker(
        "run", "--detach", "--rm", "--pull=never", "--name", name,
        "--publish", "127.0.0.1::8123", "--memory=1g", "--cpus=2", "-e", "CLICKHOUSE_USER=fixture_admin",
        "-e", f"CLICKHOUSE_PASSWORD={admin_password}", "-e", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1", _IMAGE,
    )
    try:
        port = int(docker("port", name, "8123/tcp").stdout.strip().rsplit(":", 1)[1])
        deadline = monotonic() + 20
        while True:
            try:
                with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=0.5)) as connection:
                    connection.request("GET", "/ping")
                    with connection.getresponse() as response:
                        if response.status == 200 and response.read() == b"Ok.\n":
                            break
            except (OSError, http.client.HTTPException):
                pass
            if monotonic() >= deadline:
                pytest.fail("Isolated ClickHouse HTTP listener did not start")
            sleep(0.1)

        reader_settings = "readonly=2"
        timeout_setup = ""
        if slow_view:
            reader_settings += ", max_execution_time=0.5, max_block_size=10"
            timeout_setup = """
                CREATE OR REPLACE VIEW rt.events_1m AS
                SELECT toString(sleepEachRow(0.1)) AS result FROM numbers(100);
            """
        docker(
            "exec", "-i", name, "clickhouse-client", "--user", "fixture_admin",
            "--password", admin_password, "--multiquery", input=_DDL.read_text(encoding="utf-8") + f"""
            CREATE USER reader IDENTIFIED WITH sha256_password BY '{reader_password}'
                SETTINGS {reader_settings};
            GRANT SELECT ON rt.* TO reader;
            INSERT INTO rt.window_revisions VALUES
                ('events_1m', 60000, 120000, 'view', 1, 'old', 'provisional', 120000, 'old'),
                ('events_1m', 60000, 120000, 'view', {_MAX_UINT}, '{{"count":2}}', 'final', 180000, 'close'),
                ('revenue_1m', 60000, 120000, 'books', 4, '{{"revenue":55}}', 'final', 180000, 'close'),
                ('active_users_5m', 0, 300000, '', 5, '{{"count":3}}', 'final', 300000, 'close'),
                ('top_products_5m', 0, 300000, '', 6, '{{"products":[]}}', 'final', 300000, 'close');
            INSERT INTO rt.window_revisions
                SELECT 'events_1m', number * 60000 + 120000, number * 60000 + 180000,
                    'view', 7, 'fixture', 'final', 180000, 'close'
                FROM numbers(1001);
            {timeout_setup}
        """,
        )
        with closing(clickhouse.connect(_target(port), "reader", reader_password)) as client:
            yield client
    finally:
        docker("stop", "--timeout", "1", name)


@pytest.mark.parametrize(("view", "revision"), [
    ("events_1m", _MAX_UINT), ("revenue_1m", "4"), ("active_users_5m", "5"), ("top_products_5m", "6"),
])
def test_real_view_masks_and_typed_windows(owned_clickhouse, view, revision):
    result = run_query(
        owned_clickhouse,
        f'SELECT * FROM "rt"."{view}" WHERE window_start < 120000 AND revision = {revision} LIMIT 1',
        masks={("rt", view): {"dimension", "job_version"}},
    )
    assert result["status"] == "success"
    assert result["columns"] == ["window_start", "window_end", "revision", "result", "status", "updated_at"]
    assert len(result["rows"]) == 1
    row = result["rows"][0]
    assert (row[2], row[4]) == (revision, "final")
    if view == "events_1m":
        assert row == ["60000", "120000", _MAX_UINT, '{"count":2}', "final", "180000"]
    assert result["limitReached"] is False


def test_real_row_limits_empty_read_and_fixed_read_regression(owned_clickhouse):
    result = run_query(owned_clickhouse, f"{_SELECT} LIMIT 99999", masks={})
    assert (result["status"], len(result["rows"]), result["limitReached"]) == ("success", 1000, True)
    result = run_query(owned_clickhouse, f"{_SELECT} LIMIT 0", masks={})
    assert (result["status"], result["columns"], result["rows"]) == ("success", ["revision"], [])
    assert owned_clickhouse._request("SELECT getSetting('readonly'), getSetting('max_execution_time')") == [[2, 5]]


@pytest.mark.parametrize("owned_clickhouse", [True], indirect=True)
def test_real_clickhouse_execution_timeout(owned_clickhouse):
    result = run_query(
        owned_clickhouse, "SELECT result FROM rt.events_1m LIMIT 100", masks={}, timeout_ms=8000,
    )
    _assert_failure(result, "timeout", "timeout")
    assert result["elapsedMs"] < 8000
