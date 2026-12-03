"""U5 pre-integration checks using fixed reads and the checked-in realtime DDL."""

import json
from pathlib import Path
import shutil
import subprocess
import time
from unittest.mock import Mock
from uuid import uuid4

import pytest

from db_explorer.admission import Rejected
from db_explorer.catalog_read import build_reader
from db_explorer.clickhouse import ClickHouseClient
from db_explorer.targets import TargetRegistry


_IMAGE = "clickhouse/clickhouse-server:25.3"
_DDL = Path(__file__).resolve().parents[1] / "realtime" / "clickhouse.sql"
_VIEWS = (
    "rt.events_1m",
    "rt.revenue_1m",
    "rt.active_users_5m",
    "rt.top_products_5m",
)
_COLUMNS = (
    ("window_start", "UInt64"),
    ("window_end", "UInt64"),
    ("dimension", "String"),
    ("revision", "UInt64"),
    ("result", "String"),
    ("status", "LowCardinality(String)"),
    ("updated_at", "UInt64"),
    ("job_version", "LowCardinality(String)"),
)


@pytest.fixture(scope="module")
def clickhouse_read():
    if shutil.which("docker") is None:
        pytest.skip("Docker is required for the isolated ClickHouse fixture")

    def docker(*args, **kwargs):
        return subprocess.run(
            ("docker", "--host", "unix:///var/run/docker.sock", *args),
            capture_output=True, text=True, timeout=30, **kwargs,
        )

    if docker("image", "inspect", _IMAGE).returncode:
        pytest.skip("The local Docker daemon or cached ClickHouse 25.3 image is unavailable")

    name = f"dbx-ch-u5-{uuid4().hex}"
    passwords = {user: uuid4().hex for user in ("fixture_admin", "rt_reader", "view_reader")}
    docker(
        "run", "--detach", "--rm", "--pull=never", "--network", "none", "--name", name,
        "--memory=1g", "--cpus=2", "-e", "CLICKHOUSE_USER=fixture_admin",
        "-e", f"CLICKHOUSE_PASSWORD={passwords['fixture_admin']}",
        "-e", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1", _IMAGE, check=True,
    )
    try:
        def query(user, sql, *options, check=True):
            return docker(
                "exec", "-i", name, "clickhouse-client", "--host", "127.0.0.1",
                "--user", user, "--password", passwords[user], *options, input=sql, check=check,
            )

        deadline = time.monotonic() + 20
        while query("fixture_admin", "SELECT 1", check=False).returncode:
            if time.monotonic() >= deadline:
                pytest.fail("Isolated ClickHouse fixture did not start")
            time.sleep(0.25)

        query("fixture_admin", _DDL.read_text(encoding="utf-8") + f"""
            CREATE USER rt_reader IDENTIFIED WITH sha256_password BY '{passwords['rt_reader']}'
                SETTINGS readonly=2;
            GRANT SELECT ON rt.* TO rt_reader;
            CREATE USER view_reader IDENTIFIED WITH sha256_password BY '{passwords['view_reader']}'
                SETTINGS readonly=2;
            GRANT SELECT ON rt.events_1m TO view_reader;
            INSERT INTO rt.window_revisions VALUES
                ('events_1m', 0, 60000, 'view', 0, '{{"count":3}}', 'final', 60000, 'close'),
                ('events_1m', 60000, 120000, 'view', 1, '{{"count":1}}', 'provisional', 120000, 'old'),
                ('events_1m', 60000, 120000, 'view', 9007199254740993, '{{"count":2}}', 'final', 180000, 'close'),
                ('events_1m', 120000, 180000, 'purchase', 3, '{{"count":1}}', 'provisional', 180000, 'stream'),
                ('revenue_1m', 60000, 120000, 'books', 4, '{{"revenue":55}}', 'final', 180000, 'close');
        """, "--multiquery")

        def read(sql, *options, user="rt_reader", check=True):
            return query(user, sql, *options, check=check)

        yield read
    finally:
        docker("stop", "--timeout", "1", name, check=True)


@pytest.mark.parametrize("view", _VIEWS)
def test_registered_views_expose_the_common_clickhouse_types(clickhouse_read, view):
    rows = clickhouse_read(f"DESCRIBE TABLE {view} FORMAT TSVRaw").stdout.splitlines()
    assert tuple(tuple(row.split("\t")[:2]) for row in rows) == _COLUMNS


@pytest.mark.parametrize(("since", "row_limit", "includes_earlier"), [
    (0, 1, False),
    (0, 2, True),
    (60000, 2, False),
])
def test_native_typed_filter_and_limit_preserve_final_revision(
    clickhouse_read, since, row_limit, includes_earlier,
):
    response = clickhouse_read(
        """
        SELECT window_start, revision, result, status
        FROM rt.events_1m
        WHERE window_start >= {since:UInt64} AND dimension = {dimension:String}
        ORDER BY window_start DESC
        LIMIT {row_limit:UInt64}
        FORMAT JSONCompact
        """,
        f"--param_since={since}", "--param_dimension=view", f"--param_row_limit={row_limit}",
    )
    document = json.loads(response.stdout)
    expected = [["60000", "9007199254740993", '{"count":2}', "final"]]
    if includes_earlier:
        expected.append(["0", "0", '{"count":3}', "final"])
    assert document["rows"] == len(expected)
    assert document["data"] == expected


def test_readonly_grants_and_application_allowlist_are_separate(clickhouse_read):
    assert clickhouse_read("SELECT getSetting('readonly')").stdout.strip() == "2"
    assert clickhouse_read("CHECK GRANT INSERT ON rt.window_revisions").stdout.strip() == "0"
    raw = clickhouse_read("SELECT metric FROM rt.window_revisions WHERE metric = 'revenue_1m' LIMIT 1")
    assert raw.stdout.strip() == "revenue_1m"

    assert clickhouse_read(
        "CHECK GRANT SELECT ON rt.events_1m", user="view_reader",
    ).stdout.strip() == "1"
    denied = clickhouse_read(
        "SELECT window_start FROM rt.events_1m LIMIT 1", user="view_reader", check=False,
    )
    assert denied.returncode != 0
    assert "ACCESS_DENIED" in denied.stderr and "rt.window_revisions" in denied.stderr


def test_realtime_dispatch_accepts_only_fixed_operations_and_registered_names():
    registry = TargetRegistry([{
        "id": "realtime", "name": "Realtime", "tab": "mart", "engine": "clickhouse",
        "host": "127.0.0.1", "port": 8123, "database": "rt", "tls": "disable",
    }])
    target = registry.resolve("realtime")
    read = build_reader(registry, [])
    client = Mock(spec=ClickHouseClient)

    assert read(target, client, "rt.list", {}) == {"status": "ok", "marts": list(_VIEWS)}
    for name in ("rt.window_revisions", "rt.unregistered", "events_1m"):
        assert read(target, client, "rt.latest", {"name": name}) == {
            "status": "missing", "reason": "unknown_mart",
        }
    with pytest.raises(Rejected, match="^invalid_request$"):
        read(target, client, "rt.latest", {"name": _VIEWS[0], "limit": 1})
    with pytest.raises(Rejected, match="^unknown_operation$"):
        read(target, client, "query", {})
    client._request.assert_not_called()
