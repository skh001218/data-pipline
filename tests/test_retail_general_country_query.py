"""Run the checkout overlay with RETAIL_COUNTRY_SEALED_RUNTIME set to the Dec 09 runtime.

The sealed interpreter supplies the Gateway and optional renderer dependencies.
The disposable Gold relation and Slack delivery fixture exercise the checkout
separately from the Dev recorded smoke. Expected Decimal values come from the
confirmed metric contract and are independent of the fixture SQL and renderer.
"""

from contextlib import closing, nullcontext
from datetime import date
from decimal import Decimal
from hashlib import sha256
from io import BytesIO
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Lock
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch


OVERLAY = Path(__file__).resolve().parents[1] / "examples/i1-retail/slack-overlay"
RUNTIME_VAR = "RETAIL_COUNTRY_SEALED_RUNTIME"
RUNTIME_MANIFEST_SHA256 = "e8cce9b197d0fd76125233c4565e47695392637300405e238bc1a35a235951bb"
APP, WORKSPACE = "ATEST", "TTEST"
THREAD, OTHER_THREAD = "1234567890.000001", "1234567890.000002"
SOURCE, METRIC = "online_retail_ii", "country_daily_sales"
COUNTRY, MEASURE = "United Kingdom", "sales_excluding_cancellations"
START, END = date(2010, 12, 1), date(2010, 12, 7)
QUERY = {
    "source_id": SOURCE, "metric": METRIC, "from": START.isoformat(), "to": END.isoformat(),
    "dimension_filters": {"country": COUNTRY},
}
REF = "postgres:gold_retail_slack.country_daily_sales:v2"
CHECKSUM = "a" * 64

# The confirmed GBP values are an independent oracle for the six UK dates.
EXPECTED = [
    (date(2010, 12, 1), Decimal("109636.16")),
    (date(2010, 12, 2), Decimal("95141.06")),
    (date(2010, 12, 3), Decimal("82617.38")),
    (date(2010, 12, 5), Decimal("51706.40")),
    (date(2010, 12, 6), Decimal("106644.24")),
    (date(2010, 12, 7), Decimal("193721.26")),
]

# Disposable Gold inputs in pence. Cancellation amounts use the signed measure.
GOLD_ROWS = [
    (2, "2010-12-01", COUNTRY, 10923030, -40586),
    (2, "2010-12-02", COUNTRY, 9210786, -303320),
    (2, "2010-12-03", COUNTRY, 7997088, -264650),
    (2, "2010-12-05", COUNTRY, 5092440, -78200),
    (2, "2010-12-06", COUNTRY, 10480568, -183856),
    (2, "2010-12-07", COUNTRY, 8460296, -10911830),
    (1, "2010-12-01", COUNTRY, 999, 0),
    (2, "2010-11-30", COUNTRY, 999, 0),
    (2, "2010-12-04", "France", 999, 0),
    (2, "2010-12-08", COUNTRY, 999, 0),
]


def test_retail_general_country_query(tmp_path):
    import pytest

    runtime = os.environ.get(RUNTIME_VAR)
    if not runtime:
        pytest.skip(f"set {RUNTIME_VAR} to the pinned Dec 09 runtime")
    runtime = Path(runtime).resolve()
    result = subprocess.run(
        [str(runtime / "venv/bin/python"), "-Bs", str(Path(__file__).resolve()), str(runtime)],
        cwd=tmp_path,
        env={
            "PATH": os.defpath, "LANG": "C.UTF-8", "MPLCONFIGDIR": str(tmp_path / "matplotlib"),
            "XDG_CACHE_HOME": str(tmp_path), "TMPDIR": str(tmp_path),
        },
        capture_output=True, text=True, timeout=45,
    )
    assert result.returncode == 0, result.stdout + result.stderr


class OfflineGold:
    """Execute the production SELECTs against a read-only disposable SQLite Gold view."""

    def __init__(self, db, actor):
        self.db = db
        self.trace = []
        db.executescript("""
            ATTACH ':memory:' AS gold_retail_slack;
            CREATE TABLE gold_retail_slack.country_daily_head (singleton, version);
            CREATE TABLE gold_retail_slack.country_daily_publication (version, actor_id, ref, checksum);
            CREATE TABLE gold_retail_slack.country_daily_rows
                (version, business_date, country, net_amount, cancel_amount);
            CREATE VIEW gold_retail_slack.country_daily_sales AS
                SELECT business_date, country, net_amount,
                    printf('%.2f', (net_amount - cancel_amount) / 100.0) AS sales_excluding_cancellations
                FROM country_daily_rows
                WHERE version = (SELECT version FROM country_daily_head WHERE singleton);
            INSERT INTO gold_retail_slack.country_daily_head VALUES (1, 2);
        """)
        db.execute("INSERT INTO gold_retail_slack.country_daily_publication VALUES (?, ?, ?, ?)",
                   (2, actor, REF, CHECKSUM))
        db.executemany("INSERT INTO gold_retail_slack.country_daily_rows VALUES (?, ?, ?, ?, ?)", GOLD_ROWS)
        db.execute("PRAGMA query_only = ON")

    def transaction(self):
        return nullcontext()

    def execute(self, sql, parameters=()):
        self.trace.append((sql, parameters))
        if sql.startswith(("SET TRANSACTION ", "SET LOCAL ", "SELECT pg_catalog.pg_advisory_")):
            return None
        cursor = self.db.execute(sql.replace("%s", "?"), [
            value.isoformat() if isinstance(value, date) else value for value in parameters
        ])
        if "FROM gold_retail_slack.country_daily_sales" not in sql:
            return cursor
        return SimpleNamespace(fetchall=lambda: [
            (date.fromisoformat(day), Decimal(value)) for day, value in cursor.fetchall()
        ])


class CountryRouteCases(unittest.TestCase):
    __test__ = False

    def setUp(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        self.registry = directory / "registration.sqlite"
        head = Release(2, REF, CHECKSUM)
        registry = CountrySalesRegistry(
            self.registry, approved_identity=game.USER,
            metric=MetricDefinition(MEASURE, "Signed net amount less cancellation amount", "GBP"),
            committed_head=lambda: nullcontext(head),
        )
        registry.stage(head)
        registry.publish(head)

        self.passfile = directory / "unused.pgpass"
        (directory / "launch.json").write_text(json.dumps({
            "passfile": str(self.passfile), "ledger_directory": str(directory),
        }))
        self.database = OfflineGold(self.enterContext(closing(sqlite3.connect(":memory:"))), game.USER)
        self.connect = self.enterContext(patch.object(
            operating, "publisher_connection", return_value=nullcontext(self.database),
        ))
        self.storage_guard = self.enterContext(patch.object(CountryDailyPublisher, "_check_storage"))
        self.read_approved = self.enterContext(patch.object(operating, "approval_current", return_value=True))
        self.enterContext(patch.object(operating, "CONFIG", directory))

        self.posts = []
        source = LocalSource(SimpleNamespace(channel=game.CHANNEL, user=game.USER))
        source.post = self.post
        self.game_read = Mock(return_value=[(START, 7)])
        self.gold_read = Mock(return_value=((2, REF, "2010-12-08"), [(START, (7, 0, 42, 0, 3))]))
        self.rt_fetch = Mock(return_value=[])
        rt = RealtimeBackend(fetch=self.rt_fetch)
        data = json.loads((REPO / "gateway/elp-standing.json").read_text())["data"]
        with (patch("gateway.elp_i1_game_owner.open_gold_reader", return_value=self.game_read),
              patch.object(inputs, "open_readers", return_value=(SimpleNamespace(query=self.gold_read), rt))):
            source.boundary = inputs.open_boundary(source, game.PROFILE, data)

        self.bridge = Bridge(source, workspace=WORKSPACE, app=APP, owner=game.USER,
                             channel=game.CHANNEL, profile="data-pipline", authorize_click=lambda *_: True)
        exclusive = object.__new__(RetailDemo)
        exclusive.routes = Lock()
        exclusive.queries = {}
        self.router = ClickRouter(exclusive, self.bridge, lambda *_: True)

    def post(self, context, kind, payload, *, png=None):
        _, blocks = render(kind, payload, use_tables=True)
        index = len(self.posts) + 1
        location = f"local:{index:032x}"
        ts = f"1234567891.{index:06d}"
        if kind in ("query_confirmation", "realtime_query_confirmation"):
            click_kind = "realtime_query_click" if kind == "realtime_query_confirmation" else "query_click"
            assert self.router.bind_posted_card(
                channel=game.CHANNEL, thread=context["thread"], message_ts=ts,
                kind=click_kind, location=location, token=payload["token"],
            )
        self.posts.append(SimpleNamespace(kind=kind, payload=payload, blocks=blocks, png=png,
                                          ts=ts, thread=context["thread"]))
        return location

    def tool(self, name, args):
        event = SimpleNamespace(
            raw_message={"type": "app_mention", "channel": game.CHANNEL, "user": game.USER, "ts": THREAD},
            source=SimpleNamespace(platform=SimpleNamespace(value="slack"), chat_type="group", is_bot=False,
                                   scope_id=WORKSPACE, chat_id=game.CHANNEL, profile="data-pipline"),
            internal=False, message_id=THREAD, sender_id=lambda: game.USER,
        )
        with self.bridge.admitted_turn(event):
            return self.bridge.call_tool(name, args)["structuredContent"]

    def click(self, card, *, thread=THREAD, user=None, action_id="elp_query_view"):
        return self.router.slack_action(
            {"type": "block_actions", "api_app_id": APP, "team": {"id": WORKSPACE},
             "user": {"id": game.USER if user is None else user}, "channel": {"id": game.CHANNEL},
             "message": {"ts": card.ts, "thread_ts": thread}},
            {"action_id": action_id, "type": "button"},
        )["status"]

    def test_metadata_and_query_schema(self):
        catalog = self.tool("metrics_list", {})["metrics"]
        metric, = [item for item in catalog if item["metric"] == METRIC]
        self.assertEqual((metric["source_id"], metric["unit"], metric["grains"]), (SOURCE, "GBP", ["day"]))
        self.assertEqual(metric["dimension_values"], {"country": [COUNTRY]})
        self.assertIn(MEASURE, metric["definition"])
        self.assertIn("Europe/London", metric["definition"])
        described = self.tool("source_describe", {"source_id": SOURCE})
        self.assertEqual(described["tables"][METRIC]["columns"], {
            "business_date": "date", "country": "text", MEASURE: "numeric",
        })

        schema, = [tool["inputSchema"] for tool in self.bridge.list_tools() if tool["name"] == "query"]
        Draft202012Validator(schema).validate(QUERY)
        for invalid in (
            dict(QUERY, metric="net_amount"), dict(QUERY, dimension_filters={"country": "France"}),
            dict(QUERY, version=1), dict(QUERY, to="2011-01-20"),
            {key: value for key, value in QUERY.items() if key != "to"},
        ):
            with self.subTest(invalid=invalid):
                self.assertEqual(self.tool("query", invalid)["status"], "rejected")
        self.assertEqual(self.posts, [])
        self.connect.assert_not_called()

    def test_only_approved_view_reads_and_displays_all_six_uk_dates(self):
        draw = self.enterContext(patch.object(graph, "render_graph", wraps=graph.render_graph))
        self.assertEqual(self.tool("query", QUERY)["status"], "confirmation_required")
        card, = self.posts
        self.assertEqual((card.kind, card.thread, card.png), ("query_confirmation", THREAD, None))
        self.assertNotIn("display_rows", card.payload)
        self.assertEqual(self.click(card, thread=OTHER_THREAD), "denied")
        self.assertEqual(self.click(card, user="UOTHER"), "denied")
        self.read_approved.assert_not_called()
        self.connect.assert_not_called()
        draw.assert_not_called()
        self.assertEqual(self.database.trace, [])
        self.assertEqual(self.posts, [card])

        self.assertEqual(self.click(card), "posted")
        _, result = self.posts
        self.assertEqual((result.kind, result.thread), ("query_result", THREAD))
        self.assertEqual(list(map(tuple, result.payload["display_rows"])), EXPECTED)
        self.assertIn("버전 2", result.payload["source_label"])
        draw.assert_called_once()
        chart_query, chart_rows = draw.call_args.args
        self.assertEqual(list(map(tuple, chart_rows)), EXPECTED)
        self.assertEqual(
            (chart_query.country, chart_query.first_day, chart_query.last_day, chart_query.timezone,
             chart_query.version, chart_query.ref, chart_query.checksum),
            (COUNTRY, START, END, "Europe/London", 2, REF, CHECKSUM),
        )
        table, = [block for block in result.blocks if block["type"] == "table"]
        self.assertEqual(len(table["rows"]), 7)
        self.assertEqual(
            [[cell["text"] for cell in row] for row in table["rows"][1:]],
            [[day.isoformat(), f"{value:,.2f}"] for day, value in EXPECTED],
        )
        with Image.open(BytesIO(result.png)) as chart:
            self.assertEqual(chart.format, "PNG")
            chart.verify()
        self.assertEqual(self.database.trace[0][0], "SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY")
        sales_reads = [(sql, params) for sql, params in self.database.trace
                       if "FROM gold_retail_slack.country_daily_sales" in sql]
        self.assertEqual(sales_reads, [(
            self.database.trace[-1][0], (COUNTRY, START, END, 32),
        )])
        self.storage_guard.assert_called_once_with(self.database)
        self.rt_fetch.assert_not_called()
        self.gold_read.assert_not_called()
        self.game_read.assert_not_called()
        self.assertEqual(self.click(card), "denied")
        self.connect.assert_called_once_with(self.passfile, read_only=True)
        self.assertEqual(len(self.posts), 2)

    def test_mismatched_registry_rejects_before_reading_sales(self):
        with closing(sqlite3.connect(self.registry)) as db, db:
            db.execute("UPDATE country_sales_release SET checksum = ? WHERE version = 2", ("b" * 64,))
        self.assertEqual(self.tool("query", QUERY)["status"], "confirmation_required")
        card, = self.posts
        self.assertEqual(self.click(card), "query_failed")
        self.connect.assert_called_once()
        self.assertTrue(any("country_daily_head" in sql for sql, _ in self.database.trace))
        self.assertFalse(any("FROM gold_retail_slack.country_daily_sales" in sql for sql, _ in self.database.trace))
        self.assertEqual(self.posts, [card])

    def test_expired_read_approval_blocks_connection_and_result(self):
        self.assertEqual(self.tool("query", QUERY)["status"], "confirmation_required")
        card, = self.posts
        self.read_approved.return_value = False
        self.assertEqual(self.click(card), "query_failed")
        self.connect.assert_not_called()
        self.assertEqual(self.database.trace, [])
        self.assertEqual(self.posts, [card])

    def test_game_and_existing_retail_gold_keep_their_readers(self):
        for source, metric, reader in (
            (game.SOURCE, "match_count", self.game_read), (SOURCE, "daily_sales", self.gold_read),
        ):
            with self.subTest(metric=metric):
                args = {"source_id": source, "metric": metric, "from": START.isoformat()}
                self.assertEqual(self.tool("query", args)["status"], "confirmation_required")
                reader.assert_not_called()
                self.assertEqual(self.click(self.posts[-1]), "posted")
                reader.assert_called_once()
        self.connect.assert_not_called()

    def test_realtime_keeps_its_view_action_and_reader(self):
        args = {
            "source_id": RT_SOURCE, "metric": "rt.events_1m",
            "from": "2026-12-09T00:00:00Z", "to": "2026-12-09T00:01:00Z",
        }
        self.assertEqual(self.tool("query", args)["status"], "confirmation_required")
        card, = self.posts
        self.assertEqual(card.kind, "realtime_query_confirmation")
        self.assertEqual(self.click(card), "denied")
        self.rt_fetch.assert_not_called()
        self.assertEqual(self.click(card, action_id="elp_realtime_view"), "posted")
        self.rt_fetch.assert_called_once()
        self.connect.assert_not_called()


if __name__ == "__main__":
    runtime = Path(sys.argv.pop(1)).resolve()
    REPO = runtime / "repo"
    manifest = (runtime.parent / "runtime-manifest.jsonl").read_bytes()
    assert sha256(manifest).hexdigest() == RUNTIME_MANIFEST_SHA256, "unexpected sealed runtime manifest"
    entries = {entry["path"]: entry for entry in map(json.loads, manifest.splitlines())}
    for name in (
        "repo/elp-standing-release/bridge.py", "repo/elp-standing-release/slack_publisher.py",
        "repo/elp-standing-release/tool_contract.py", "repo/gateway/elp-standing.json",
        "repo/gateway/elp_standing_inputs.py", "repo/gateway/elp_host_bootstrap.py",
        "repo/gateway/elp_country_daily/delivery.py", "repo/gateway/elp_country_daily/operating.py",
        "repo/gateway/elp_country_daily/graph.py", "repo/gateway/elp_country_daily/demo.py",
        "product/src/nl_mart/country_daily_demo.py", "product/src/nl_mart/retail_country_registry.py",
        "product/src/nl_mart/retail_slack_publisher.py",
    ):
        assert sha256((runtime / name).read_bytes()).hexdigest() == entries[name]["sha256"], name

    sys.path[:0] = [str(OVERLAY), str(REPO), str(REPO / "elp-standing-release"),
                    str(runtime / "product/src")]
    with patch("socket.socket.connect", side_effect=AssertionError("network disabled in offline test")), \
         patch("socket.socket.connect_ex", side_effect=AssertionError("network disabled in offline test")), \
         patch("psycopg.connect", side_effect=AssertionError("PostgreSQL disabled in offline test")):
        import gateway
        import gateway.elp_country_daily

        gateway.__path__.insert(0, str(OVERLAY / "gateway"))
        gateway.elp_country_daily.__path__.insert(0, str(OVERLAY / "gateway/elp_country_daily"))

        from bridge import Bridge
        from gateway import elp_i109_inputs as inputs, elp_standing_inputs as game
        from gateway.elp_country_daily import graph, operating, registered_query as country
        from gateway.elp_country_daily.delivery import ClickRouter
        from gateway.elp_country_daily.demo import RetailDemo
        from gateway.elp_host_bootstrap import LocalSource
        from jsonschema import Draft202012Validator
        from nl_mart.retail_country_registry import CountrySalesRegistry, MetricDefinition, Release
        from nl_mart.retail_slack_publisher import CountryDailyPublisher
        from PIL import Image
        from serving.l6_realtime_backend import RealtimeBackend, SOURCE_ID as RT_SOURCE
        from slack_publisher import render

        assert Path(inputs.__file__).parent == OVERLAY / "gateway"
        assert Path(country.__file__).parent == OVERLAY / "gateway/elp_country_daily"
        unittest.main(verbosity=2)
