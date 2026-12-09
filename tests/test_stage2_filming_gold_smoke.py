"""Run the filming Slack sequence and a publication rollback on offline Gold."""

from datetime import date
from decimal import Decimal
import json
import os
from pathlib import Path
import subprocess
from types import SimpleNamespace
from unittest.mock import Mock

import psycopg
import pytest
from psycopg import sql

from db_explorer import stage2_silver
from nl_mart import query_presentation
from nl_mart.approval import Status
from nl_mart.data_pipline_design import DesignReview
from nl_mart.offline_adapter import RawResponse, ScriptedAdapter
from nl_mart.registered_chart_query import ChartQueryCard
from nl_mart.stage2_query import QueryStatus
from nl_mart.stage2_service import Stage2CreateCard
from test_stage2_game_dynamic_gold_e2e import (
    ACTOR, BOT_ID, BOT_USER, CASES, CATEGORY, CONTEXT, CREATE, END, FIXED_FILTER,
    MART, METRIC, REPLAY, START, VIDEO_ANSWER, VIDEO_DESIGN, VIDEO_QUERIES, VIEW,
    ChartSlack, _authority_file, _columns, _relations, _source_points, _verify_png,
)
from test_stage2_game_dynamic_gold_e2e import (  # noqa: F401 - shared offline fixtures
    chart_font, enrolled_game, game_count_admin, game_source, patched_gateway, postgres, pytestmark,
)

REGISTRY = "mart_registry"
ACL_DIR = Path(__file__).resolve().parents[1] / "examples" / "stage2-filming-registry"
REGISTRY_COLUMNS = {
    "mart_name": ("text", "NO"),
    "table_name": ("text", "NO"),
    "time_column": ("text", "NO"),
    "category_column": ("text", "YES"),
    "metric_column": ("text", "NO"),
    "metric_unit": ("text", "NO"),
    "source_ref": ("text", "NO"),
    "current_version": ("integer", "NO"),
    "published_at": ("timestamp with time zone", "NO"),
}
EXPECTED_ROWS = [
    (date(2026, 11, day), category, Decimal(amount))
    for day, category, amount in (
        (1, "CURRENCY", 1100),
        (1, "SKIN", 5500),
        (2, "SEASON_PASS", 11000),
        (3, "CURRENCY", 2200),
        (8, "SKIN", 5500),
        (9, "SEASON_PASS", 11000),
        (10, "CURRENCY", 11000),
    )
]


def _install_acl(admin, params, schema, registry):
    container = os.environ.get("STAGE2_DISPOSABLE_PG_CONTAINER")
    if container:
        database = os.environ["STAGE2_DISPOSABLE_PG_DB"]
        assert database == params["dbname"]
        docker = ["docker", "--host", "unix:///var/run/docker.sock"]
        info = subprocess.run(
            [*docker, "container", "inspect", container], check=True, capture_output=True, timeout=5,
        )
        (fixture,) = json.loads(info.stdout)
        assert fixture["Config"]["Labels"]["owner"] == "dev-runner-2-stage2-filming-registry"
        assert fixture["HostConfig"]["NetworkMode"] == "none"
        assert any(
            mount["Type"] == "bind" and mount["Destination"] == "/s"
            and Path(mount["Source"]).resolve() == Path(params["host"]).resolve()
            for mount in fixture["Mounts"]
        )
        for script in ("publisher.sql", "explorer-reader.sql"):
            applied = subprocess.run(
                [*docker, "exec", "-i", container, "psql", "-X", "-h", "/s", "-U", "postgres",
                 "-d", database, "-v", f"gold_schema={schema}", "-v", "writer_role=stage2_writer",
                 "-v", "reader_role=stage2_reader"],
                input=(ACL_DIR / script).read_text(encoding="utf-8"),
                capture_output=True, text=True, timeout=10,
            )
            assert applied.returncode == 0, applied.stdout + applied.stderr
        return

    namespace = sql.Identifier(schema)
    admin.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO stage2_reader, stage2_writer").format(namespace))
    admin.execute(sql.SQL("GRANT CREATE ON SCHEMA {} TO stage2_writer").format(namespace))
    admin.execute(sql.SQL("GRANT SELECT ON {} TO stage2_reader, stage2_writer").format(registry))
    admin.execute(sql.SQL("GRANT INSERT ON {} TO stage2_writer").format(registry))
    admin.execute(sql.SQL("GRANT UPDATE (current_version, published_at) ON {} TO stage2_writer").format(registry))
    admin.execute(sql.SQL("""
        ALTER DEFAULT PRIVILEGES FOR ROLE stage2_writer IN SCHEMA {}
        GRANT SELECT ON TABLES TO stage2_reader
    """).format(namespace))


@pytest.fixture
def filming_game(game_source, enrolled_game):
    from nl_mart.stage2_filming_gold import (
        create_stage2_filming_gold_store,
        provision_stage2_filming_registry,
    )

    admin, params = game_source
    demo, jobs, silver, source_connections = enrolled_game
    schema = demo.enrollment.gold_target
    assert schema == f"gold_{demo.target.source_id}"
    namespace = sql.Identifier(schema)
    registry, mart = sql.Identifier(schema, REGISTRY), sql.Identifier(schema, MART)
    admin.execute(sql.SQL("CREATE SCHEMA {} AUTHORIZATION stage2_provisioner").format(namespace))
    try:
        provision_stage2_filming_registry(
            demo.enrollment, connect=lambda: psycopg.connect(**params, user="stage2_provisioner"),
        )
        _install_acl(admin, params, schema, registry)

        def connect_read():
            return psycopg.connect(**params, user="stage2_reader")

        def connect_write():
            return psycopg.connect(**params, user="stage2_writer", autocommit=True)

        def make_store(*, writer=connect_write):
            return create_stage2_filming_gold_store(
                demo.enrollment, target=demo.target, metric_id=METRIC, category_column=CATEGORY,
                connect_read=connect_read, connect_write=writer,
            )

        yield SimpleNamespace(
            admin=admin, demo=demo, jobs=jobs, silver=silver, source_connections=source_connections,
            schema=schema, mart=mart, registry=registry, make_store=make_store,
            connect_read=connect_read, connect_write=connect_write,
        )
    finally:
        admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(namespace))


def _primary_key(conn, relation):
    (columns,) = conn.execute("""
        SELECT array_agg(a.attname::text ORDER BY k.position)
        FROM pg_constraint c
        CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS k(attnum, position)
        JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum
        WHERE c.conrelid = %s::regclass AND c.contype = 'p'
    """, (relation.as_string(conn),)).fetchone()
    return columns


def _record_result(monkeypatch, service, method):
    original = getattr(service, method)
    results = []

    def invoke(*args, **kwargs):
        result = original(*args, **kwargs)
        results.append(result)
        return result

    monkeypatch.setattr(service, method, invoke)
    return results


def test_filming_gold_video_sequence(patched_gateway, chart_font, filming_game, monkeypatch, tmp_path):
    from nl_mart.stage2_filming_gold_binding import bind_stage2_filming_gold

    game = filming_game
    admin, demo = game.admin, game.demo
    read_registry = sql.SQL("""
        SELECT mart_name, table_name, time_column, category_column, metric_column, metric_unit,
               source_ref, current_version, published_at
        FROM {}
    """).format(game.registry)
    registry_only = _relations(admin, game.schema)
    assert set(registry_only) == {REGISTRY}
    assert _columns(admin, game.schema, REGISTRY) == REGISTRY_COLUMNS
    assert _primary_key(admin, game.registry) == ["mart_name"]
    with game.connect_read() as reader:
        assert reader.execute(read_registry).fetchall() == []
    assert admin.execute("SELECT count(*) FROM game_demo.purchases").fetchone() == (10,)
    (watermark,) = admin.execute("SELECT max(purchased_at) FROM game_demo.purchases").fetchone()
    source_connect_count = len(game.source_connections)

    replay = json.loads(REPLAY.read_text(encoding="utf-8"))
    design, queries = replay["design"], replay["queries"]
    assert "stage2 design " + design["request"] == VIDEO_DESIGN
    assert "stage2 answer " + json.dumps(design["answer"], separators=(",", ":")) == VIDEO_ANSWER
    assert tuple(turn["request"] for turn in queries) == VIDEO_QUERIES
    model = ScriptedAdapter(
        RawResponse(json.dumps(turn["response"], ensure_ascii=False)) for turn in (design, *queries)
    )
    open_gold = Mock(wraps=bind_stage2_filming_gold(
        demo.enrollment, target=demo.target, metric_id=METRIC, category_column=CATEGORY,
        connect_read=game.connect_read, connect_write=game.connect_write,
    ))
    read_silver = Mock(wraps=stage2_silver.read_stage2_silver_grouped)
    monkeypatch.setattr(stage2_silver, "read_stage2_silver_grouped", read_silver)
    render = Mock(wraps=query_presentation.render_chart_png)
    monkeypatch.setattr(query_presentation, "render_chart_png", render)

    scope = SimpleNamespace(app="A123", workspace="T123", user=ACTOR.user_id, channel=ACTOR.channel_id)
    authority = _authority_file(tmp_path, patched_gateway, scope, game, model, open_gold, chart_font, monkeypatch)
    slack = ChartSlack(scope)
    receiver = patched_gateway.build(scope, authority).attach(
        slack, slack, lambda dest: dest == (scope, CONTEXT.thread_id), BOT_ID, BOT_USER,
    )
    review, draft, approvals, publications, query_cards, views = (
        _record_result(monkeypatch, receiver.service, method)
        for method in ("start_design", "follow_design", "prepare_create", "create", "start_query", "view")
    )

    thread = CONTEXT.thread_id
    receiver.route_text(VIDEO_DESIGN, thread)
    assert isinstance(review[-1].detail, DesignReview)
    assert review[-1].detail.kind == "examples"
    receiver.route_text(VIDEO_ANSWER, thread)
    assert draft[-1].model_output() == {"status": "draft_validated"}
    (card,) = approvals
    assert isinstance(card, Stage2CreateCard)
    assert (card.mart_name, card.relation, card.category_column, card.timezone, card.filter_value) == (
        MART, "game_demo.purchases", CATEGORY, "Asia/Seoul", "COMPLETED",
    )
    open_gold.assert_not_called()
    read_silver.assert_not_called()
    assert _relations(admin, game.schema) == registry_only
    assert admin.execute(read_registry).fetchall() == []

    slack.click(CREATE, thread=thread)
    assert [outcome.status for outcome in publications] == [Status.PUBLISHED]
    open_gold.assert_called_once_with(demo.enrollment, target=demo.target, metric_id=METRIC, category_column=CATEGORY)
    read_silver.assert_called_once()
    assert read_silver.call_args.args == (game.silver,)

    measure = "완료 결제 합계"
    chart_labels = {"day": "일자", CATEGORY: patched_gateway.CATEGORY_LABEL}
    for index, (phrase, (chart, axes, _)) in enumerate(zip(VIDEO_QUERIES, CASES, strict=True), start=1):
        labels = tuple(chart_labels[axis] for axis in axes)
        receiver.route_text("stage2 query " + phrase, thread)
        query = query_cards[-1]
        assert isinstance(query, ChartQueryCard)
        assert (query.chart, query.dimensions, query.metrics, query.period, query.filters, query.data_as_of) == (
            chart, labels, (measure,), (START.isoformat(), END.isoformat()), FIXED_FILTER, watermark,
        )
        assert len(slack.uploads) == render.call_count == index - 1
        slack.click(VIEW, thread=thread)
        assert views == [QueryStatus.SENT] * index
        assert len(slack.uploads) == render.call_count == index
        points = _source_points(admin, axes, ranked=chart == "bar")
        assert sum(point[-1] for point in points) == Decimal("47300")
        assert render.call_args.kwargs == dict(
            chart=chart, dimensions=labels, measure=measure, unit="원",
            rows=points, font_path=chart_font.resolve(), title=measure,
        )
        upload = slack.uploads[-1]
        assert (upload["channel"], upload["thread_ts"]) == (ACTOR.channel_id, thread)
        (attachment,) = upload["file_uploads"]
        _verify_png(attachment["file"])

    assert set(_relations(admin, game.schema)) == {REGISTRY, MART}
    mart_columns = _columns(admin, game.schema, MART)
    assert {name: kind for name, (kind, _) in mart_columns.items()} == {
        "version": "integer", "day": "date", "category": "text", "total": "numeric",
    }
    assert mart_columns["category"][1] == "NO"
    assert _primary_key(admin, game.mart) == ["version", "day", "category"]
    with game.connect_read() as reader:
        (registered,) = reader.execute(read_registry).fetchall()
        assert registered[:-1] == (MART, MART, "day", "category", "total", "원", "game_demo.purchases", 1)
        assert registered[-1].utcoffset() is not None
        assert reader.execute(sql.SQL("""
            SELECT d.day, d.category, d.total
            FROM {} AS d JOIN {} AS r ON d.version = r.current_version
            WHERE r.mart_name = %s AND r.table_name = %s
            ORDER BY d.day, d.category
        """).format(game.mart, game.registry), (MART, MART)).fetchall() == EXPECTED_ROWS
        assert reader.execute(sql.SQL("SELECT count(*), sum(total) FROM {}").format(game.mart)).fetchone() == (
            7, Decimal("47300"),
        )
    read_silver.assert_called_once()
    assert len(game.source_connections) == source_connect_count
    assert [json.loads(call.prompt)["request"] for call in model.requests] == [design["request"], *VIDEO_QUERIES]
    assert all(call.repair_for is None for call in model.requests)


def test_filming_gold_post_write_rollback(filming_game):
    game = filming_game
    writers = []

    def connect_write():
        conn = game.connect_write()
        writers.append(conn)
        return conn

    store = game.make_store(writer=connect_write)
    target = game.demo.target
    rows = [(day.isoformat(), category, total) for day, category, total in EXPECTED_ROWS]
    first = store.publish_and_register(target, rows, before_commit=lambda: True, idempotency_key="first")
    assert first.version == 1
    # A physical version that the registry never selected must remain invisible to current reads.
    unregistered_row = (99, START, "CURRENCY", Decimal("999"))
    game.admin.execute(sql.SQL("""
        INSERT INTO {} (version, day, category, total) VALUES (%s, %s, %s, %s)
    """).format(game.mart), unregistered_row)
    read_registry = sql.SQL("SELECT * FROM {}").format(game.registry)
    read_mart = sql.SQL("SELECT * FROM {} ORDER BY version, day, category").format(game.mart)
    registry_before = game.admin.execute(read_registry).fetchall()
    mart_before = game.admin.execute(read_mart).fetchall()
    relations_before = _relations(game.admin, game.schema)
    assert len(registry_before) == 1
    published_rows = [(1, *row) for row in EXPECTED_ROWS]
    assert mart_before == [*published_rows, unregistered_row]

    injected = RuntimeError("injected failure after filming Gold writes")
    observed_versions = []

    def recheck():
        conn = writers[-1]
        assert conn.execute("""
            SELECT EXISTS (
                SELECT FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory' AND granted
            )
        """).fetchone() == (True,)
        (version,) = conn.execute(sql.SQL("SELECT current_version FROM {}").format(game.registry)).fetchone()
        observed_versions.append(version)
        if len(observed_versions) == 1:
            assert version == first.version
            assert conn.execute(read_mart).fetchall() == mart_before
            return True
        assert version == first.version + 1
        assert conn.execute(read_mart).fetchall() == [
            *published_rows, *((version, *row) for row in EXPECTED_ROWS), unregistered_row,
        ]
        # A separate session still sees the original publication before rollback.
        assert game.admin.execute(read_registry).fetchall() == registry_before
        assert game.admin.execute(read_mart).fetchall() == mart_before
        raise injected

    with pytest.raises(RuntimeError, match="injected failure after filming Gold writes") as failure:
        store.publish_and_register(target, rows, before_commit=recheck, idempotency_key="rollback")
    assert failure.value is injected
    assert observed_versions == [1, 2]
    assert _relations(game.admin, game.schema) == relations_before
    assert game.admin.execute(read_registry).fetchall() == registry_before
    assert game.admin.execute(read_mart).fetchall() == mart_before
    assert store.read_registered(METRIC) == store.read_committed(target) == first
    assert store.read_category_rows(first, START, END) == [
        {"day": day, "category": category, "total": total}
        for day, category, total in EXPECTED_ROWS
    ]
