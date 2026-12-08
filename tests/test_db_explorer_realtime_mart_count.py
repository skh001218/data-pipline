"""Exact realtime row counts on the existing Explorer read path."""
from contextlib import closing
from pathlib import Path
import shutil
import subprocess
from unittest.mock import Mock
from uuid import uuid4

import pytest

from db_explorer import clickhouse, mart_catalog
from db_explorer.catalog_read import build_reader
from db_explorer.targets import TargetRegistry
from test_db_explorer_mart_catalog import _container, _docker, _wait_for


_ROOT = Path(__file__).resolve().parents[1]
_MARTS = ("rt.events_1m", "rt.revenue_1m", "rt.active_users_5m", "rt.top_products_5m")
_WINDOW = [60000, 120000, "final", 180000, "fixture"]


def _reader(port=8123):
    registry = TargetRegistry([dict(
        id="realtime", name="Realtime", tab="mart", engine="clickhouse",
        host="127.0.0.1", port=port, database="rt", tls="disable",
    )])
    return registry.resolve("realtime"), build_reader(registry, [])


def _count_document(rows):
    return {"meta": [{"name": "row_count", "type": "UInt64"}], "data": rows}


@pytest.mark.parametrize(("name", "rows", "count"), [
    (_MARTS[0], [_WINDOW], "18446744073709551615"),
    (_MARTS[1], [_WINDOW], 1234),
    (_MARTS[2], [], "0"),
    (_MARTS[3], [], 0),
])
def test_count_is_exact_through_existing_latest_dispatch(monkeypatch, name, rows, count):
    monkeypatch.setattr(mart_catalog, "monotonic", lambda: 100)
    target, read = _reader()
    client = Mock(spec=clickhouse.ClickHouseClient)
    client._request.return_value = rows
    client._query.return_value = _count_document([[count]])

    assert read(target, client, "rt.list", {}) == {"status": "ok", "marts": list(_MARTS)}
    client._query.assert_not_called()
    data = read(target, client, "rt.latest", {"name": name})

    assert data["row_count"] == {"status": "ok", "value": str(count)}
    assert data["status"] == ("ok" if rows else "missing")
    assert data["latest_window_start"] == (60000 if rows else None)
    client._query.assert_called_once_with(f"SELECT count() AS row_count FROM {name}", 105)


@pytest.mark.parametrize("name", ["events_1m", "rt.window_revisions", "rt.events_1m; SELECT 1"])
def test_unknown_names_cannot_trigger_count_reads(name):
    target, read = _reader()
    client = Mock(spec=clickhouse.ClickHouseClient)
    assert read(target, client, "rt.latest", {"name": name}) == {
        "status": "missing", "reason": "unknown_mart",
    }
    client._request.assert_not_called()
    client._query.assert_not_called()


@pytest.mark.parametrize(("result", "reason"), [
    (clickhouse._QueryTimeout("private diagnostic"), "timeout"),
    (clickhouse.ClickHouseConnectionError("private diagnostic"), "count_query_failed"),
    (_count_document([]), "invalid_count_data"),
    (_count_document([[1], [2]]), "invalid_count_data"),
    (_count_document([[True]]), "invalid_count_data"),
    (_count_document([["18446744073709551616"]]), "invalid_count_data"),
    (_count_document([["1.0"]]), "invalid_count_data"),
    ({"meta": [{"name": "row_count", "type": "String"}], "data": [["1"]]}, "invalid_count_data"),
])
def test_count_failure_preserves_latest_window_metadata(result, reason):
    target, read = _reader()
    client = Mock(spec=clickhouse.ClickHouseClient)
    client._request.return_value = [_WINDOW]
    if isinstance(result, Exception):
        client._query.side_effect = result
    else:
        client._query.return_value = result

    data = read(target, client, "rt.latest", {"name": _MARTS[0]})

    assert data["status"] == "ok"
    assert data["latest"] == [data["final"]]
    assert data["final"]["job_version"] == "fixture"
    assert data["row_count"] == {"status": "unavailable", "reason": reason}


def test_count_matches_direct_serving_views_with_revisions_and_empty_marts():
    admin_password, reader_password = uuid4().hex, uuid4().hex
    with _container(
        "clickhouse/clickhouse-server:25.3", 8123, "-e", "CLICKHOUSE_USER=fixture_admin",
        "-e", f"CLICKHOUSE_PASSWORD={admin_password}", "-e", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1",
    ) as (container, port):
        def admin(query, *, check=True):
            return _docker("exec", container, "clickhouse-client", "--user", "fixture_admin",
                           "--password", admin_password, "--multiquery", "--query", query, check=check)

        _wait_for(lambda: admin("SELECT 1", check=False))
        admin((_ROOT / "realtime/clickhouse.sql").read_text() + f"""
            SYSTEM STOP MERGES rt.window_revisions;
            INSERT INTO rt.window_revisions VALUES
            ('events_1m', 60000, 120000, 'view', 1, '{{}}', 'provisional', 120000, 'old'),
            ('events_1m', 60000, 120000, 'purchase', 2, '{{}}', 'provisional', 120000, 'old'),
            ('revenue_1m', 60000, 120000, 'books', 3, '{{}}', 'provisional', 120000, 'old');
            INSERT INTO rt.window_revisions VALUES
            ('events_1m', 60000, 120000, 'view', 4, '{{}}', 'final', 180000, 'new'),
            ('events_1m', 120000, 180000, 'view', 5, '{{}}', 'provisional', 180000, 'new');
            CREATE USER fixture_reader IDENTIFIED WITH sha256_password BY '{reader_password}' SETTINGS readonly=2;
            GRANT SELECT ON rt.* TO fixture_reader;
        """)
        assert admin("SELECT count() FROM rt.window_revisions").stdout.strip() == "5"
        target, read = _reader(port)
        with closing(clickhouse.connect(target, "fixture_reader", reader_password)) as client:
            for name, expected in zip(_MARTS, ("3", "1", "0", "0"), strict=True):
                assert admin(f"SELECT count() FROM {name}").stdout.strip() == expected
                result = read(target, client, "rt.latest", {"name": name})
                assert result["row_count"] == {"status": "ok", "value": expected}


def test_realtime_count_renders_in_simple_and_expert_modes():
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node.js is required for the browser regression")
    subprocess.run([node, "-e", r"""
        const assert = require("node:assert/strict");
        const { readFileSync } = require("node:fs");
        const { setImmediate: flush } = require("node:timers/promises");
        const { runInNewContext } = require("node:vm");

        class Element {
          children = [];
          dataset = {};
          value = "";
          ownText = "";
          get textContent() { return this.ownText + this.children.map((node) => node.textContent).join(""); }
          set textContent(text) { this.replaceChildren(); this.ownText = text; }
          get childElementCount() { return this.children.length; }
          append(...children) { this.children.push(...children); }
          add(option) { this.append(option); }
          replaceChildren(...children) { this.ownText = ""; this.children = children; }
          setAttribute() {}
          addEventListener() {}
          querySelectorAll() { return []; }
        }

        async function render(expertMode, latest) {
          let panes;
          const root = new Element();
          const name = "rt.events_1m";
          const selected = { name, kind: "rt", args: { name }, view: "latest" };
          const requests = [];
          runInNewContext(readFileSync("db_explorer/web/marts.js", "utf8"), {
            document: { createElement: () => new Element() },
            window: { DBExplorer: { registerPanes(_kind, views) { panes = views; } } },
            AbortController, AbortSignal, performance, Option: Element,
            async fetch(path, options) {
              if (path === "/api/session") return Response.json({ csrf: "token" });
              assert.equal(path, "/api/explorer/read");
              const { op, args } = JSON.parse(options.body);
              assert.equal(args.name, name);
              requests.push(op);
              if (op === "rt.latest") return Response.json({ data: latest });
              assert.equal(op, "rt.preview");
              return Response.json({ data: {
                status: "ok", columns: [], masked_columns: [], rows: [], limit: 20, has_more: false,
              } });
            },
          });
          panes.details({
            root, expertMode, connection: { id: "realtime" }, setQueryStatus() {},
            signal: new AbortController().signal,
            state: { openObjects: new Map([[name, selected]]), activeObjectId: name, events: new EventTarget() },
          });
          await flush();
          assert.deepEqual(requests, expertMode ? ["rt.latest"] : ["rt.preview", "rt.latest"]);
          if (!expertMode) assert.match(root.textContent, /표시할 행이 없습니다/);
          return root.textContent;
        }

        (async () => {
          const latest = { status: "ok", latest_window_start: 60000, latest: [{ status: "final" }] };
          for (const expert of [false, true]) {
            assert.match(await render(expert, { ...latest, row_count: { status: "ok", value: "9007199254740993" } }),
              /정확한 행 수\s*9,007,199,254,740,993행/);
            assert.match(await render(expert, { status: "missing", row_count: { status: "ok", value: "0" } }),
              /정확한 행 수\s*0행/);
            assert.match(await render(expert, { ...latest, row_count: { status: "unavailable", reason: "timeout" } }),
              /정확한 행 수\s*조회할 수 없음 · 조회 시간이 초과되었습니다/);
          }
        })().catch((error) => { console.error(error); process.exitCode = 1; });
    """], check=True, cwd=_ROOT, timeout=15)
