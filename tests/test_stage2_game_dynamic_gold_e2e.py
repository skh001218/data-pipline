"""Exercise create-on-approval against the pinned game source and Slack Gateway."""

from dataclasses import replace
from datetime import date
from decimal import Decimal
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock, create_autospec

import psycopg
import pytest
from psycopg import sql

from db_explorer import stage2_silver
from db_explorer.stage2_mart_catalog import Stage2MartCatalog
from nl_mart import query_presentation
from nl_mart.approval import Action, Outcome, Status
from nl_mart.data_pipline_design import DesignReview
from nl_mart.offline_adapter import RawResponse, ScriptedAdapter
from nl_mart.registered_chart_query import ChartQueryCard
from nl_mart.slack_user_gate import Permission
from nl_mart.stage2_gold_store import PublicationConflict
from nl_mart.stage2_query import QueryStatus
from nl_mart.stage2_service import Stage2CreateCard
from test_stage2_chart_gateway_delivery import POST_452, POST_CHARTS, SUCCESSOR
from test_stage2_demo_e2e import ACTOR, CONTEXT, OTHER_THREAD
from test_stage2_game_category_charts_e2e import (
    CASES, CATEGORY, END, FIXED_FILTER, MART, METRIC, REPLAY, START,
    _source_points,
)
from test_stage2_game_counts_e2e import _register_source, game_count_admin  # noqa: F401
from test_stage2_game_source_e2e import (  # noqa: F401
    SOURCE_SQL, _assert_purchase_first_load, game_source, pytestmark,
)
from test_stage2_gold_store import postgres  # noqa: F401 - disposable Unix-socket fixture
from test_stage2_public_gateway_renderer import (
    BASE_SHA256, BOT_ID, BOT_USER, CREATE, PATCH, VIEW, SlackDouble, _posted_button_matches,
)
from test_stage2_slack_chart_e2e import _verify_png, chart_font  # noqa: F401


SOURCE_SHA256 = "3f8c8a7629cf9c4959ccc9129cf74be9fc6479272f6e1dbba3d31bfc287d12ec"
VIDEO_DESIGN = "stage2 design 게임의 날짜별·상품 종류별 완료 결제액 마트를 만들어 줘"
VIDEO_ANSWER = 'stage2 answer {"example_calculation":"confirm"}'
VIDEO_QUERIES = (
    "2026-11-01부터 2026-11-10까지 일별 완료 결제액을 보여줘",
    "2026-11-01부터 2026-11-10까지 상품 종류별 완료 결제액 막대로 보여줘",
    "2026-11-01부터 2026-11-10까지 날짜별 상품 종류별 완료 결제액 누적 막대로 보여줘",
    "2026-11-01부터 2026-11-10까지 날짜별 상품 종류별 완료 결제액 히트맵으로 보여줘",
)
REGISTRY = "stage2_mart_registry"
REGISTRY_COLUMNS = {
    "mart_name": "text", "table_name": "text", "source_id": "text", "metric_id": "text",
    "version": "bigint", "ref": "text", "checksum": "text", "idempotency_key": "text",
    "source_stamp": "text", "column_roles": "jsonb", "data_as_of": "timestamp with time zone",
    "category_policy_sha256": "text", "published_at": "timestamp with time zone",
}


@pytest.fixture
def patched_gateway(tmp_path, monkeypatch):
    base = os.environ.get("STAGE2_PUBLIC_BASE")
    if not base:
        pytest.skip("set STAGE2_PUBLIC_BASE to the pinned Dec09 elp_stage2.py")
    source = Path(base).read_bytes()
    assert sha256(source).hexdigest() == BASE_SHA256
    local = tmp_path / "runtime" / "repo" / "gateway" / "elp_stage2.py"
    local.parent.mkdir(parents=True)
    local.write_bytes(source)
    (tmp_path / "stage2-operation.lock").touch()
    for patch, expected in ((PATCH, POST_452), (SUCCESSOR, POST_CHARTS)):
        applied = subprocess.run(
            ["patch", "--batch", "--forward", "--fuzz=0", "-p1", "-i", str(patch)],
            cwd=local.parent.parent, capture_output=True, text=True, timeout=10,
        )
        assert applied.returncode == 0, applied.stdout + applied.stderr
        assert sha256(local.read_bytes()).hexdigest() == expected

    publisher = ModuleType("slack_publisher")
    publisher.Destination = lambda scope, thread: (scope, thread)
    publisher.TS = re.compile(r"[0-9]{10}\.[0-9]{6}")
    publisher.matches = lambda pattern, value: isinstance(value, str) and pattern.fullmatch(value) is not None
    publisher.obj = lambda value: value if isinstance(value, dict) else {}
    host = ModuleType("gateway.elp_multiplex")
    host._posted_button_matches = _posted_button_matches
    for module in (publisher, host):
        monkeypatch.setitem(sys.modules, module.__name__, module)
    spec = spec_from_file_location("stage2_dynamic_gold_gateway", local)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class ChartSlack(SlackDouble):
    def __init__(self, scope):
        super().__init__(scope)
        self.uploads = []

    def files_upload_v2(self, **payload):
        self.uploads.append(payload)
        return {"ok": True, "files": [{"id": f"F{len(self.uploads)}"}]}


def _columns(admin, schema, table):
    return {
        name: (type_name, nullable)
        for name, type_name, nullable in admin.execute("""
            SELECT column_name, data_type, is_nullable
            FROM information_schema.columns WHERE table_schema = %s AND table_name = %s
        """, (schema, table))
    }


def _relations(admin, schema):
    return dict(admin.execute("""
        SELECT c.relname, c.oid
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = %s AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
    """, (schema,)))


@pytest.fixture(scope="module")
def enrolled_game(game_source, game_count_admin):
    admin, _ = game_source
    source_admin, connection, source_connections = game_count_admin
    assert sha256(Path(SOURCE_SQL).read_bytes()).hexdigest() == SOURCE_SHA256
    purchases = SimpleNamespace(
        schema="game_demo", table="purchases", relation="game_demo.purchases", mart=MART,
        values=admin.execute("""
            SELECT row_to_json(p)::text FROM game_demo.purchases AS p ORDER BY purchase_id
        """).fetchall(),
    )
    demo = _register_source(source_admin, connection, purchases, "purchase_id")
    assert demo.metric == METRIC
    jobs = source_admin._jobs
    silver = _assert_purchase_first_load(jobs, demo)
    return demo, jobs, silver, source_connections


@pytest.fixture
def dynamic_game(game_source, enrolled_game):
    from nl_mart.stage2_dynamic_gold import create_stage2_dynamic_gold_store, provision_stage2_mart_registry

    admin, params = game_source
    demo, jobs, silver, source_connections = enrolled_game
    schema = demo.enrollment.gold_target
    assert schema == f"gold_{demo.target.source_id}"
    reader, writer = (sql.Identifier(name) for name in ("stage2_reader", "stage2_writer"))
    registry = sql.Identifier(schema, REGISTRY)
    admin.execute(sql.SQL("CREATE SCHEMA {} AUTHORIZATION stage2_provisioner").format(sql.Identifier(schema)))
    provision_stage2_mart_registry(
        demo.enrollment, connect=lambda: psycopg.connect(**params, user="stage2_provisioner"),
    )
    admin.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}, {}").format(sql.Identifier(schema), reader, writer))
    admin.execute(sql.SQL("GRANT CREATE ON SCHEMA {} TO {}").format(sql.Identifier(schema), writer))
    admin.execute(sql.SQL("GRANT SELECT ON {} TO {}, {}").format(registry, reader, writer))
    admin.execute(sql.SQL("GRANT INSERT ON {} TO {}").format(registry, writer))
    admin.execute(sql.SQL("""
        ALTER DEFAULT PRIVILEGES FOR ROLE {} IN SCHEMA {} GRANT SELECT ON TABLES TO {}
    """).format(writer, sql.Identifier(schema), reader))

    def connect_read(*, cursor_factory=None):
        return psycopg.connect(**params, user="stage2_reader", cursor_factory=cursor_factory)

    def connect_write():
        return psycopg.connect(**params, user="stage2_writer", autocommit=True)

    def make_store(
        target=demo.target, metric=METRIC, *, category_column=None, measure_names=(), cursor_factory=None,
    ):
        return create_stage2_dynamic_gold_store(
            demo.enrollment, target=target, metric_id=metric,
            connect_read=lambda: connect_read(cursor_factory=cursor_factory), connect_write=connect_write,
            category_column=category_column, measure_names=measure_names,
        )

    try:
        yield SimpleNamespace(
            admin=admin, demo=demo, jobs=jobs, silver=silver, source_connections=source_connections,
            schema=schema, registry=registry, make_store=make_store,
            connect_read=connect_read, connect_write=connect_write,
        )
    finally:
        admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def _assert_registry_contract(admin, schema, registry):
    columns = _columns(admin, schema, REGISTRY)
    assert {name: definition[0] for name, definition in columns.items()} == REGISTRY_COLUMNS
    for name in ("data_as_of", "category_policy_sha256"):
        assert columns[name][1] == "YES"
    constraints = {
        (kind, tuple(keys)) for kind, keys in admin.execute("""
            SELECT c.contype, ARRAY(
                SELECT a.attname::text FROM unnest(c.conkey) WITH ORDINALITY AS k(attnum, position)
                JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum ORDER BY k.position
            )
            FROM pg_constraint c WHERE c.conrelid = %s::regclass AND c.contype IN ('p', 'u')
        """, (registry.as_string(admin),))
    }
    assert constraints == {("p", ("mart_name", "version")), ("u", ("mart_name", "idempotency_key"))}


def _authority_file(tmp_path, gateway, scope, game, model, open_gold, chart_font, monkeypatch):
    ports = ModuleType("stage2_dynamic_game_test_ports")
    ports.JOBS, ports.MODEL, ports.open_gold = game.jobs, model, open_gold
    monkeypatch.setitem(sys.modules, ports.__name__, ports)

    def write(name, content):
        path = tmp_path / name
        path.write_text(content, encoding="utf-8")
        path.chmod(0o600)
        return {"path": str(path), "sha256": sha256(path.read_bytes()).hexdigest()}

    provenance = game.demo.provenance
    evidence, digest = game.jobs.read_first_load_receipt(provenance)
    authority = write("authority.json", json.dumps({
        "expires_at": "2099-01-01T00:00:00+00:00",
        "commit": gateway.COMMIT,
        "approved": True,
        "supersedes_revoked_phase2": True,
        "source_id": provenance.source_id,
        "source_version": provenance.version,
        "object_id": provenance.object_id,
        "config_sha256": provenance.config_sha256,
        "job_id": evidence.result.directory.name,
        "silver_sha256": digest,
        "explorer_url": "https://explorer.fixture.invalid/",
        "registry": write("registry.json", json.dumps({
            "app": scope.app, "workspace": scope.workspace,
            "channels": {scope.channel: {scope.user: Permission.QUERY_CREATE.value}},
            "category_column": CATEGORY, "chart_font": str(chart_font.resolve()),
        })),
        "snapshot": write("snapshot.py", f"from {ports.__name__} import JOBS, MODEL\n"),
        "gold": write("gold.py", f"from {ports.__name__} import open_gold\n"),
    }))
    return authority["path"]


def test_game_dynamic_gold_create_and_chart_replay(patched_gateway, chart_font, dynamic_game, monkeypatch, tmp_path):
    from nl_mart.stage2_dynamic_gold_binding import bind_stage2_dynamic_gold

    game = dynamic_game
    admin, demo, registry = game.admin, game.demo, game.registry
    mart = sql.Identifier(game.schema, MART)
    read_registry = sql.SQL("SELECT * FROM {} ORDER BY mart_name, version").format(registry)
    read_mart = sql.SQL("SELECT version, day, product_type, total FROM {} ORDER BY version, day, product_type").format(mart)
    source_connect_count = len(game.source_connections)
    _assert_registry_contract(admin, game.schema, registry)
    registry_only = _relations(admin, game.schema)
    assert set(registry_only) == {REGISTRY}

    def assert_unpublished():
        assert _relations(admin, game.schema) == registry_only
        assert admin.execute(read_registry).fetchall() == []

    expected = [(date.fromisoformat(day), category, total)
                for day, category, total in _source_points(admin, ("day", CATEGORY))]
    assert len(expected) == 7
    assert sum(total for _, _, total in expected) == Decimal("47300.00")
    rows = [(day.isoformat(), category, total) for day, category, total in expected]
    (watermark,) = admin.execute("SELECT MAX(purchased_at) FROM game_demo.purchases").fetchone()
    store = game.make_store(category_column=CATEGORY)
    assert store.read_committed(demo.target) is None
    assert store.read_registered(METRIC) is None
    deny_final_recheck = Mock(side_effect=(True, False))
    with pytest.raises(PermissionError):
        store.publish_and_register(demo.target, rows, before_commit=deny_final_recheck, idempotency_key="denied")
    assert deny_final_recheck.call_count == 2
    assert_unpublished()

    replay = json.loads(REPLAY.read_text(encoding="utf-8"))
    assert replay["mode"] == "scripted_replay"
    design, queries = replay["design"], replay["queries"]
    assert "stage2 design " + design["request"] == VIDEO_DESIGN
    assert "stage2 answer " + json.dumps(design["answer"], separators=(",", ":")) == VIDEO_ANSWER
    assert tuple(turn["request"] for turn in queries) == VIDEO_QUERIES
    model = ScriptedAdapter(
        RawResponse(json.dumps(turn["response"], ensure_ascii=False)) for turn in (design, *queries, design)
    )
    read_silver = Mock(wraps=stage2_silver.read_stage2_silver_grouped)
    read_categories = create_autospec(type(store).read_category_rows, side_effect=type(store).read_category_rows)
    monkeypatch.setattr(stage2_silver, "read_stage2_silver_grouped", read_silver)
    monkeypatch.setattr(type(store), "read_category_rows", read_categories)
    render = Mock(wraps=query_presentation.render_chart_png)
    monkeypatch.setattr(query_presentation, "render_chart_png", render)
    receiver_type = patched_gateway.Receiver
    send_rows = create_autospec(receiver_type.send_rows, side_effect=receiver_type.send_rows)
    send_presentation = create_autospec(
        receiver_type.send_presentation, side_effect=receiver_type.send_presentation,
    )
    monkeypatch.setattr(receiver_type, "send_rows", send_rows)
    monkeypatch.setattr(receiver_type, "send_presentation", send_presentation)

    bound = bind_stage2_dynamic_gold(
        demo.enrollment, target=demo.target, metric_id=METRIC, category_column=CATEGORY,
        connect_read=game.connect_read, connect_write=game.connect_write,
    )
    open_gold = create_autospec(bound, side_effect=bound)
    scope = SimpleNamespace(app="A123", workspace="T123", user=ACTOR.user_id, channel=ACTOR.channel_id)
    authority = _authority_file(tmp_path, patched_gateway, scope, game, model, open_gold, chart_font, monkeypatch)
    slack = ChartSlack(scope)
    route = patched_gateway.build(scope, authority)
    receiver = route.attach(
        slack, slack, lambda dest: dest[0] == scope and dest[1] != OTHER_THREAD, BOT_ID, BOT_USER,
    )
    service = receiver.service

    def record_result(method):
        results = []
        original = getattr(service, method)

        def invoke(*args, **kwargs):
            result = original(*args, **kwargs)
            results.append(result)
            return result

        monkeypatch.setattr(service, method, invoke)
        return results

    review, draft, cards, publications, query_cards, views = (
        record_result(method) for method in (
            "start_design", "follow_design", "prepare_create", "create", "start_query", "view",
        )
    )

    def prepare_approval():
        receiver.route_text(VIDEO_DESIGN, CONTEXT.thread_id)
        assert isinstance(review[-1].detail, DesignReview) and review[-1].detail.kind == "examples"
        receiver.route_text(VIDEO_ANSWER, CONTEXT.thread_id)
        assert draft[-1].model_output() == {"status": "draft_validated"}
        assert isinstance(cards[-1], Stage2CreateCard)
        assert (cards[-1].mart_name, cards[-1].category_column) == (MART, CATEGORY)

    prepare_approval()
    assert service.create(cards[-1].token, replace(CONTEXT, thread_id=OTHER_THREAD), Action.CREATE) == (
        Outcome(Status.UNAPPROVED)
    )
    open_gold.assert_not_called()
    read_silver.assert_not_called()
    assert_unpublished()
    with game.connect_read() as conn:
        assert Stage2MartCatalog(conn).list_marts() == {"status": "ok", "marts": [], "stage2_unpublished": False}

    slack.click(CREATE, thread=CONTEXT.thread_id)
    assert publications[-1].status == Status.PUBLISHED, publications[-1]
    open_gold.assert_called_once_with(demo.enrollment, target=demo.target, metric_id=METRIC, category_column=CATEGORY)
    read_silver.assert_called_once()
    assert read_silver.call_args.args == (game.silver,)
    assert set(read_silver.call_args.kwargs["columns"]) == {"purchased_at", "paid_amount", CATEGORY, "payment_status"}

    first = store.read_registered(METRIC)
    assert first is not None and first == store.read_committed(demo.target)
    assert first.version == 1
    assert store.read_registered("unregistered.total") is None
    relations = _relations(admin, game.schema)
    assert relations == {**registry_only, MART: relations[MART]}
    assert {name: definition[0] for name, definition in _columns(admin, game.schema, MART).items()} == {
        "version": "bigint", "day": "date", CATEGORY: "text", "total": "numeric",
    }
    assert admin.execute(read_mart).fetchall() == [(first.version, *row) for row in expected]
    assert admin.execute(sql.SQL("SELECT count(*), sum(total) FROM {}").format(mart)).fetchone() == (
        7, Decimal("47300.00"),
    )

    (registered,) = admin.execute(sql.SQL("""
        SELECT mart_name, table_name, source_id, metric_id, version, ref, checksum, idempotency_key,
               source_stamp, column_roles, data_as_of, category_policy_sha256, published_at FROM {}
    """).format(registry)).fetchall()
    assert registered[:7] == (MART, MART, demo.target.source_id, METRIC, first.version, first.ref, first.checksum)
    key, stamp, column_roles, as_of, policy, published_at = registered[7:]
    assert key
    source = demo.enrollment.source
    assert json.loads(stamp) == [source.version, source.relation, source.silver_identity]
    assert column_roles == {"time": "day", "category": CATEGORY, "measures": ["total"]}
    assert as_of == watermark
    assert re.fullmatch("[0-9a-f]{64}", policy)
    assert published_at.utcoffset() is not None
    assert store.read_data_as_of(first, category_policy_sha256=policy) == watermark

    relation = demo.table.relation
    with game.connect_read() as conn:
        catalog = Stage2MartCatalog(conn)
        listing = catalog.list_marts()
        assert listing["status"] == "ok" and listing["stage2_unpublished"] is False
        (listed,) = listing["marts"]
        assert (listed["mart_id"], listed["source_id"], listed["source_table"], listed["published_version"]) == (
            MART, demo.target.source_id, relation, first.version,
        )
        assert listed["has_publication"] is True and listed["published_at"] == published_at
        catalog_key = (listed["binding_id"], MART)
        overview = catalog.overview(*catalog_key)
        assert overview["status"] == "ok" and overview["mart"] == listed
        assert overview["row_count"] == {"status": "ok", "value": 7}
        assert (overview["grain"], overview["dimensions"], overview["measures"]) == ("day", [CATEGORY], ["total"])
        preview = catalog.preview(*catalog_key, limit=7)
        assert preview["status"] == "ok" and preview["has_more"] is False
        assert preview["columns"] == ["day", CATEGORY, "total"]
        assert preview["rows"] == [{"day": day, CATEGORY: category, "total": total}
                                   for day, category, total in expected]
        lineage = catalog.lineage(*catalog_key)
        assert lineage["status"] == "ok"
        assert lineage["nodes"] == [{"kind": "source_table", "name": relation}, {"kind": "mart", "name": MART}]
        assert lineage["edges"] == [{"kind": "lineage", "from": relation, "to": MART}]

    measure_label = "완료 결제 합계"
    chart_labels = {"day": "일자", CATEGORY: patched_gateway.CATEGORY_LABEL}
    output_dir = Path(os.environ.get("STAGE2_CHART_OUTPUT_DIR") or tmp_path)
    output_dir.mkdir(parents=True, exist_ok=True)
    thread = CONTEXT.thread_id
    for index, (phrase, (chart, axes, _)) in enumerate(zip(VIDEO_QUERIES, CASES, strict=True), start=1):
        labels = tuple(chart_labels[axis] for axis in axes)
        receiver.route_text("stage2 query " + phrase, thread)
        card = query_cards[-1]
        assert isinstance(card, ChartQueryCard), card
        assert (card.chart, card.dimensions, card.metrics, card.period, card.filters, card.data_as_of) == (
            chart, labels, (measure_label,), (START.isoformat(), END.isoformat()), FIXED_FILTER, watermark,
        )
        assert len(slack.uploads) == read_categories.call_count == render.call_count == index - 1
        assert send_presentation.call_count == index - 1
        slack.click(VIEW, thread=thread)
        assert views[-1] == QueryStatus.SENT
        assert read_categories.call_count == render.call_count == send_presentation.call_count == len(slack.uploads) == index
        assert read_categories.call_args.args[1:] == (first, START, END)
        assert read_categories.call_args.kwargs == {"category_policy_sha256": policy}
        _, _, presentation = send_presentation.call_args.args
        points = _source_points(admin, axes, ranked=chart == "bar")
        assert render.call_args.kwargs == dict(
            chart=chart, dimensions=labels, measure=measure_label, unit="원",
            rows=points, font_path=chart_font.resolve(), title=measure_label,
        )
        assert presentation.headings == (*labels, f"{measure_label} (원)")
        assert presentation.summary == (f"결과 {len(points)}개", f"{measure_label} 합계: 47,300.00 원")
        (attachment,) = presentation.charts
        uploaded = slack.uploads[-1]
        assert (uploaded["channel"], uploaded["thread_ts"]) == (ACTOR.channel_id, thread)
        assert uploaded["file_uploads"][0]["file"] == attachment.png
        artifact = output_dir / f"dynamic-gold-{chart}.png"
        artifact.write_bytes(uploaded["file_uploads"][0]["file"])
        _verify_png(artifact.read_bytes())

    def publish(data, key):
        return store.publish_and_register(
            demo.target, data, before_commit=lambda: True, idempotency_key=key,
            data_as_of=watermark, category_policy_sha256=policy,
        )

    prepare_approval()
    assert store.read_registered(METRIC) == first
    assert admin.execute(read_mart).fetchall() == [(first.version, *row) for row in expected]
    slack.click(CREATE, thread=CONTEXT.thread_id)
    assert [outcome.status for outcome in publications] == [Status.UNAPPROVED, Status.PUBLISHED, Status.PUBLISHED]
    second = store.read_registered(METRIC)
    assert second is not None
    assert second.version == first.version + 1
    assert publish(rows, key) == first
    assert store.read_committed(demo.target) == store.read_registered(METRIC) == second
    with pytest.raises(PublicationConflict):
        store.read_category_rows(first, START, END, category_policy_sha256=policy)
    with pytest.raises(PublicationConflict):
        store.read_data_as_of(first, category_policy_sha256=policy)
    with game.connect_read() as conn:
        catalog = Stage2MartCatalog(conn)
        assert catalog.preview(*catalog_key) == {"status": "missing"}
        (current,) = catalog.list_marts()["marts"]
        assert current["published_version"] == second.version
        assert catalog.preview(current["binding_id"], MART, limit=7)["rows"] == preview["rows"]

    second_rows = [{"day": day, "category": category, "total": total} for day, category, total in expected]
    registry_before = admin.execute(read_registry).fetchall()
    physical_before = admin.execute(read_mart).fetchall()
    assert len(registry_before) == 2
    assert physical_before == [(version, *row) for version in (first.version, second.version) for row in expected]

    send_rows.assert_not_called()
    assert len(game.source_connections) == source_connect_count
    assert [json.loads(call.prompt)["request"] for call in model.requests] == [
        design["request"], *VIDEO_QUERIES, design["request"],
    ]
    assert all(call.repair_for is None for call in model.requests)
    for _, message, _ in slack.posts:
        public = json.dumps([message["text"], message["blocks"]], ensure_ascii=False).casefold()
        assert not any(word in public for word in ("구독", "재연", "미검증", "해시", "receipt"))

    admin.execute("""
        CREATE FUNCTION fail_dynamic_gold_insert() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION 'dynamic Gold test failure after row insert';
        END
        $$
    """)
    admin.execute(sql.SQL("""
        CREATE TRIGGER test_fail_dynamic_gold AFTER INSERT ON {}
        FOR EACH ROW EXECUTE FUNCTION fail_dynamic_gold_insert()
    """).format(mart))
    try:
        with pytest.raises(psycopg.errors.RaiseException, match="dynamic Gold test failure after row insert"):
            publish(rows, "injected-failure")
    finally:
        admin.execute(sql.SQL("DROP TRIGGER test_fail_dynamic_gold ON {}").format(mart))
        admin.execute("DROP FUNCTION fail_dynamic_gold_insert()")

    assert _relations(admin, game.schema) == relations
    assert admin.execute(read_registry).fetchall() == registry_before
    assert admin.execute(read_mart).fetchall() == physical_before
    assert store.read_committed(demo.target) == store.read_registered(METRIC) == second
    assert store.read_category_rows(second, START, END, category_policy_sha256=policy) == second_rows


def test_dynamic_gold_daily_and_named_counts_share_registry(dynamic_game):
    game = dynamic_game
    admin = game.admin
    daily = replace(game.demo.target, name="DailyPayments")
    counts = replace(game.demo.target, name="DailyPurchaseCounts")
    daily_metric, counts_metric = f"{daily.name}.total", f"{counts.name}.purchases"
    measures = ("purchases", "Purchasers")
    daily_store = game.make_store(daily, daily_metric)
    count_store = game.make_store(counts, counts_metric, measure_names=measures)

    expected = admin.execute("""
        SELECT count(*), count(DISTINCT player_id), sum(paid_amount)
        FROM game_demo.purchases
        WHERE payment_status = 'COMPLETED'
          AND (purchased_at AT TIME ZONE 'Asia/Seoul')::date = %s
    """, (START,)).fetchone()
    purchase_count, buyer_count, total = expected
    day = START.isoformat()
    publish = {"before_commit": lambda: True, "idempotency_key": "same-key"}
    daily_release = daily_store.publish_and_register(daily, [(day, total)], **publish)
    count_release = count_store.publish_and_register(
        counts, [(day, {"purchases": purchase_count, "Purchasers": buyer_count})], **publish,
    )
    assert daily_store.read_registered(daily_metric) == daily_release
    assert count_store.read_registered(counts_metric) == count_release
    assert daily_release.version == count_release.version == 1
    assert daily_store.read_rows(daily_release, START, END) == [{"day": START, "total": total}]
    (count_row,) = count_store.read_rows(count_release, START, END)
    assert count_row == {"day": START, "purchases": purchase_count, "Purchasers": buyer_count}
    assert all(type(count_row[name]) is int for name in measures)
    assert set(_relations(admin, game.schema)) == {REGISTRY, daily.name, counts.name}

    assert admin.execute(sql.SQL("""
        SELECT mart_name, table_name, column_roles, data_as_of, category_policy_sha256
        FROM {} ORDER BY mart_name COLLATE "C"
    """).format(game.registry)).fetchall() == [
        (daily.name, daily.name, {"time": "day", "category": None, "measures": ["total"]}, None, None),
        (counts.name, counts.name, {"time": "day", "category": None, "measures": list(measures)}, None, None),
    ]
    count_columns = {name: spec[0] for name, spec in _columns(admin, game.schema, counts.name).items()}
    assert count_columns.pop("version") == "bigint"
    assert count_columns.pop("day") == "date"
    assert set(count_columns) == set(measures)
    assert set(count_columns.values()) <= {"numeric", "bigint"}
    physical = sql.Identifier(game.schema, counts.name)
    assert admin.execute(sql.SQL('SELECT version, day, purchases, "Purchasers" FROM {}').format(
        physical,
    )).fetchall() == [(1, START, purchase_count, buyer_count)]
    with pytest.raises(ValueError):
        count_store.publish_and_register(counts, [(day, {"purchases": Decimal("1.5"), "Purchasers": 1})], **publish)

    # Commit a row change from the operator connection after the reader's registry SELECT.
    # A second SQL statement must still see the data from the registry snapshot.
    changed = []

    class InterleavedRead(psycopg.Cursor):
        def execute(self, query, *args, **kwargs):
            result = super().execute(query, *args, **kwargs)
            statement = query.as_string(self) if isinstance(query, sql.Composable) else str(query)
            if REGISTRY in statement and not changed:
                admin.execute(sql.SQL("UPDATE {} SET purchases = purchases + 1 WHERE version = %s").format(
                    physical,
                ), (count_release.version,))
                changed.append(True)
            return result

    isolated_read = game.make_store(counts, counts_metric, measure_names=measures, cursor_factory=InterleavedRead)
    assert isolated_read.read_rows(count_release, START, END) == [count_row]
    assert changed
    assert admin.execute(sql.SQL("SELECT purchases FROM {}").format(physical)).fetchone() == (purchase_count + 1,)
