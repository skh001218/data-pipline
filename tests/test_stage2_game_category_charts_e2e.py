"""Replay hand-authored adapter responses through the real game publication and chart flow."""

from dataclasses import asdict, replace
from datetime import date
from decimal import Decimal
import json
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, create_autospec
from zoneinfo import ZoneInfo

import psycopg
from psycopg import sql

from db_explorer import stage2_silver
from nl_mart import query_presentation
from nl_mart.approval import Action, Outcome, Status
from nl_mart.data_pipline_design import DesignReview
from nl_mart.offline_adapter import RawResponse, ScriptedAdapter
from nl_mart.registered_chart_query import ChartQueryCard
from nl_mart.slack_user_gate import CurrentPermission, Permission, SlackUserGate
from nl_mart.stage2_gold_store import Stage2GoldStore, create_stage2_gold_store, provision_stage2_gold_store
from nl_mart.stage2_query import QueryStatus
from nl_mart.stage2_service import Stage2CreateCard, Stage2Service
from test_stage2_chart_gateway_delivery import gateway  # noqa: F401 - pinned renderer fixture
from test_stage2_demo_e2e import ACTOR, CONTEXT, OTHER_THREAD, QUERY_CONTEXT
from test_stage2_game_counts_e2e import _register_source, game_count_admin  # noqa: F401 - fixture
from test_stage2_game_source_e2e import (  # noqa: F401 - trusted handoff fixture and env gate
    TIMEZONE, _assert_purchase_first_load, game_source, pytestmark,
)
from test_stage2_gold_store import postgres  # noqa: F401 - disposable Unix-socket fixture
from test_stage2_slack_chart_e2e import _verify_png, chart_font  # noqa: F401 - fixture


REPLAY = Path(__file__).with_name("fixtures") / "stage2_game_category_replay.json"
MART = "dm_daily_payment_by_product_type"
METRIC = f"{MART}.total"
LEGACY_MART = "dm_daily_payment"
LEGACY_METRIC = f"{LEGACY_MART}.total"
CATEGORY = "product_type"
CATEGORY_LABEL = "상품 종류"
MEASURE_LABEL = "완료 결제액"
FIXED_FILTER = (("payment_status", "COMPLETED"),)
START, END = date(2026, 11, 1), date(2026, 11, 10)
CASES = (
    ("line", ("day",), ("일자",)),
    ("bar", (CATEGORY,), (CATEGORY_LABEL,)),
    ("stacked_bar", ("day", CATEGORY), ("일자", CATEGORY_LABEL)),
    ("heatmap", ("day", CATEGORY), ("일자", CATEGORY_LABEL)),
)


def _provision_gold(admin, params, demo):
    schema = sql.Identifier(demo.enrollment.gold_target)
    state, versions, daily = (
        sql.Identifier(demo.enrollment.gold_target, table)
        for table in ("stage2_category_state", "stage2_category_versions", "stage2_category_daily")
    )
    reader, writer = (sql.Identifier(demo.gold_role(access)) for access in ("reader", "writer"))
    for role in (reader, writer):
        admin.execute(sql.SQL("CREATE ROLE {} LOGIN").format(role))
    admin.execute(sql.SQL("CREATE SCHEMA {} AUTHORIZATION stage2_provisioner").format(schema))

    def connect_provisioner():
        return psycopg.connect(**params, user="stage2_provisioner")

    provision_stage2_gold_store(
        demo.enrollment, target=replace(demo.target, name=LEGACY_MART), metric_id=LEGACY_METRIC,
        connect=connect_provisioner,
    )
    provision_stage2_gold_store(
        demo.enrollment, target=demo.target, metric_id=demo.metric, category_column=CATEGORY,
        connect=connect_provisioner,
    )
    admin.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}, {}").format(schema, reader, writer))
    admin.execute(sql.SQL("GRANT SELECT ON {}, {}, {} TO {}").format(state, versions, daily, reader))
    admin.execute(sql.SQL("GRANT SELECT ON {}, {} TO {}").format(state, versions, writer))
    admin.execute(sql.SQL("GRANT INSERT ON {}, {} TO {}").format(versions, daily, writer))
    admin.execute(sql.SQL("GRANT UPDATE (committed_version, registered_version) ON {} TO {}").format(state, writer))


def _source_points(admin, dimensions, *, ranked=False):
    axes = sql.SQL(", ").join(map(sql.Identifier, dimensions))
    ordering = sql.SQL("total DESC, {}").format(axes) if ranked else axes
    return tuple(admin.execute(sql.SQL("""
        WITH completed AS (
            SELECT to_char(purchased_at AT TIME ZONE 'Asia/Seoul', 'YYYY-MM-DD') AS day,
                   product_type, paid_amount
            FROM game_demo.purchases
            WHERE payment_status = 'COMPLETED'
              AND purchased_at >= TIMESTAMPTZ '2026-11-01 00:00+09'
              AND purchased_at < TIMESTAMPTZ '2026-11-11 00:00+09'
        )
        SELECT {axes}, SUM(paid_amount) AS total
        FROM completed GROUP BY {axes} ORDER BY {ordering}
    """).format(axes=axes, ordering=ordering)).fetchall())


def test_game_category_chart_replay(chart_font, game_source, game_count_admin, monkeypatch, tmp_path, request):
    admin, params = game_source
    source_admin, connection, source_connections = game_count_admin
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
    source_connect_count = len(source_connections)
    _provision_gold(admin, params, demo)

    def make_gold(enrollment):
        assert enrollment == demo.enrollment
        return create_stage2_gold_store(
            enrollment, target=demo.target, metric_id=demo.metric, category_column=CATEGORY,
            connect_read=lambda: psycopg.connect(**params, user=demo.gold_role("reader")),
            connect_write=lambda: psycopg.connect(**params, user=demo.gold_role("writer")),
        )

    open_gold = Mock(wraps=make_gold)
    read_silver = Mock(wraps=stage2_silver.read_stage2_silver_grouped)
    read_categories = create_autospec(Stage2GoldStore.read_category_rows, side_effect=Stage2GoldStore.read_category_rows)
    read_daily = create_autospec(Stage2GoldStore.read_rows, side_effect=Stage2GoldStore.read_rows)
    render = Mock(wraps=query_presentation.render_chart_png)
    send_rows, send_presentation = Mock(), Mock()
    monkeypatch.setattr(stage2_silver, "read_stage2_silver_grouped", read_silver)
    monkeypatch.setattr(Stage2GoldStore, "read_category_rows", read_categories)
    monkeypatch.setattr(Stage2GoldStore, "read_rows", read_daily)
    monkeypatch.setattr(query_presentation, "render_chart_png", render)

    replay = json.loads(REPLAY.read_text(encoding="utf-8"))
    assert replay["mode"] == "scripted_replay"
    design, queries = replay["design"], replay["queries"]
    turns = (design, *queries)
    model = ScriptedAdapter(RawResponse(json.dumps(turn["response"], ensure_ascii=False)) for turn in turns)
    service = Stage2Service(
        jobs=jobs, gate=SlackUserGate(
            allowed_channels=(ACTOR.channel_id,),
            read_permission={ACTOR.user_id: CurrentPermission(Permission.QUERY_CREATE, True)}.get,
            write_usage=lambda event: None,
        ),
        target=demo.target, metric_id=METRIC, metric_label=MEASURE_LABEL, relation=purchases.relation,
        date_column="purchased_at", measure_column="paid_amount", timezone=TIMEZONE,
        filter_column="payment_status", filter_value="COMPLETED",
        gold_schema=demo.enrollment.gold_target, open_gold=open_gold, model=model, send_rows=send_rows,
        explorer_url="https://explorer.fixture.invalid/",
        category_column=CATEGORY, category_label=CATEGORY_LABEL, measure_unit="원",
        chart_font=chart_font, send_presentation=send_presentation,
    )
    if os.environ.get('STAGE2_PUBLIC_BASE'):
        # Join the actual patched receiver and real services for the full video path.
        # The source, Gold roles and model are already isolated above.
        import asyncio
        from unittest.mock import AsyncMock
        from test_stage2_public_gateway_renderer import BOT_ID, BOT_USER, CREATE, VIEW, SlackDouble

        gateway_module = request.getfixturevalue('gateway')
        scope = SimpleNamespace(app='A123', workspace='T123', user=ACTOR.user_id, channel=ACTOR.channel_id)

        class VideoSlack(SlackDouble):
            def __init__(self):
                super().__init__(scope)
                self.uploads = []

            def files_upload_v2(self, **payload):
                self.uploads.append(payload)
                return {'ok': True, 'files': [{'id': 'F123'}]}

            def press(self, index, action_id):
                _, message, _ = self.posts[index]
                block = message['blocks'][1]
                (button,) = (b for b in block['elements'] if b['action_id'] == action_id)
                action = {**button, 'block_id': block['block_id']}
                thread = message['thread_ts']
                body = {'type': 'block_actions', 'api_app_id': scope.app, 'team': {'id': scope.workspace},
                        'user': {'id': scope.user}, 'channel': {'id': scope.channel}, 'message': message,
                        'actions': [action], 'container': {'type': 'message', 'is_ephemeral': False,
                            'channel_id': scope.channel, 'thread_ts': thread, 'message_ts': message['ts']}}
                ack = AsyncMock()
                asyncio.run(self.handlers[action_id](ack, body, action))
                ack.assert_awaited_once_with()

        slack = VideoSlack()
        receiver = gateway_module.Stage2Route(scope, lambda: True, lambda *_: service, category_charts=True).attach(
            slack, slack, lambda dest: dest[0] == scope and dest[1] != OTHER_THREAD, BOT_ID, BOT_USER,
        )
        send_presentation.side_effect = receiver.send_presentation

        def through(receiver_method):
            """Capture the real result while exercising command/button ingress."""
            original = getattr(service, receiver_method)
            results = []

            def call(*args, **kwargs):
                result = original(*args, **kwargs)
                results.append(result)
                return result

            monkeypatch.setattr(service, receiver_method, call)
            return results

        ingress = SimpleNamespace(
            route=receiver.route_text, create=CREATE, view=VIEW,
            design_turns=through('start_design'), follow_turns=through('follow_design'),
            create_cards=through('prepare_create'), creates=through('create'),
            query_cards=through('start_query'), views=through('view'),
        )
    else:
        slack = None
        ingress = None

    if ingress is None:
        review = service.start_design(design['request'], CONTEXT)
    else:
        ingress.route('stage2 design ' + design['request'], CONTEXT.thread_id)
        review = ingress.design_turns[-1]
    assert isinstance(review.detail, DesignReview) and review.detail.kind == "examples", review
    assert review.model_output() == {"status": "review_required"}
    assert isinstance(review.continuation, str)
    if ingress is None:
        draft = service.follow_design(review.continuation, design['answer'], CONTEXT)
    else:
        ingress.route('stage2 answer ' + json.dumps(design['answer'], separators=(',', ':')), CONTEXT.thread_id)
        draft = ingress.follow_turns[-1]
    assert draft.model_output() == {"status": "draft_validated"}, draft
    assert json.loads(draft.detail.settings_json)["marts"] == design["response"]["marts"]
    assert json.loads(model.requests[0].prompt)["schema"]["dimensions"] == ["purchases.product_type"]
    create_card = service.prepare_create(draft, CONTEXT) if ingress is None else ingress.create_cards[-1]
    assert isinstance(create_card, Stage2CreateCard), create_card
    assert create_card.public_payload() == {
        "relation": "game_demo.purchases", "mart_name": MART, "date_column": "purchased_at",
        "measure_column": "paid_amount", "timezone": TIMEZONE, "category_column": CATEGORY,
        "filter_column": "payment_status", "filter_value": "COMPLETED",
        "filter_choices": (), "measures": (),
    }
    assert service.prepare_create(draft, CONTEXT, selected_filter_value="CANCELED") == Outcome(Status.INVALID)
    assert service.create(create_card.token, replace(CONTEXT, thread_id=OTHER_THREAD), Action.CREATE).status == (
        Status.UNAPPROVED
    )
    read_silver.assert_not_called()
    open_gold.assert_not_called()

    if slack is None or ingress is None:
        publication = service.create(create_card.token, CONTEXT, Action.CREATE)
    else:
        slack.press(len(slack.posts) - 1, ingress.create)
        publication = ingress.creates[-1]
    assert publication.status == Status.PUBLISHED, publication
    read_silver.assert_called_once()
    assert read_silver.call_args.args == (silver,)
    assert set(read_silver.call_args.kwargs["columns"]) == {"purchased_at", "paid_amount", CATEGORY, "payment_status"}

    period = (START.isoformat(), END.isoformat())
    (watermark,) = admin.execute("SELECT MAX(purchased_at) FROM game_demo.purchases").fetchone()
    pending = []
    for index, (turn, (chart, axes, labels)) in enumerate(zip(queries, CASES, strict=True), start=1):
        assert turn["response"] == dict(metric=METRIC, start=period[0], end=period[1],
                                        dimensions=list(axes), measures=["total"])
        context = replace(QUERY_CONTEXT, thread_id=f"1796688001.{index:06d}")
        if ingress is None:
            card = service.start_query(turn['request'], context)
        else:
            ingress.route('stage2 query ' + turn['request'], context.thread_id)
            card = ingress.query_cards[-1]
        assert isinstance(card, ChartQueryCard), card
        assert card.token
        assert asdict(card) == dict(token=card.token, metrics=(MEASURE_LABEL,), dimensions=labels,
                                    period=period, filters=FIXED_FILTER, chart=chart, data_as_of=watermark)
        assert service.view(card.token, replace(context, thread_id=OTHER_THREAD)) == QueryStatus.UNCONFIRMED
        pending.append((card, context, None if slack is None else len(slack.posts) - 1))

    # Confirmations can inspect the registered release metadata before any result rows are read.
    read_categories.assert_not_called()
    read_daily.assert_not_called()
    render.assert_not_called()
    send_presentation.assert_not_called()
    send_rows.assert_not_called()

    output_dir = Path(os.environ.get("STAGE2_CHART_OUTPUT_DIR") or tmp_path)
    output_dir.mkdir(parents=True, exist_ok=True)
    for count, ((card, context, index), (chart, axes, labels)) in enumerate(zip(pending, CASES, strict=True), start=1):
        if slack is None or ingress is None:
            assert service.view(card.token, context) == QueryStatus.SENT
        else:
            assert index is not None
            slack.press(index, ingress.view)
            assert ingress.views[-1] == QueryStatus.SENT
        assert read_categories.call_count == render.call_count == send_presentation.call_count == count
        assert read_categories.call_args.args[-2:] == (START, END)
        points = _source_points(admin, axes, ranked=chart == "bar")
        assert sum(point[-1] for point in points) == Decimal("47300.00")
        assert render.call_args.kwargs == dict(chart=chart, dimensions=labels, measure=MEASURE_LABEL, unit="원",
                                               rows=points, font_path=chart_font, title=MEASURE_LABEL)
        recipient, presentation = send_presentation.call_args.args
        assert recipient == context
        assert presentation.interpretation.endswith(" · 필터: payment_status = COMPLETED")
        assert presentation.headings == (*labels, f"{MEASURE_LABEL} (원)")
        assert presentation.summary == (f"결과 {len(points)}개", f"{MEASURE_LABEL} 합계: 47,300.00 원")
        assert presentation.data_as_of == watermark.astimezone(ZoneInfo(TIMEZONE)).isoformat(sep=" ", timespec="minutes")
        (attachment,) = presentation.charts
        assert attachment.title == MEASURE_LABEL
        artifact = output_dir / f"game-product-type-{chart}.png"
        artifact.write_bytes(attachment.png)
        _verify_png(artifact.read_bytes())
        if slack is not None:
            uploaded = slack.uploads[-1]
            assert (uploaded['channel'], uploaded['thread_ts']) == (context.channel_id, context.thread_id)
            assert uploaded['file_uploads'][0]['file'] == attachment.png

    if slack is not None:
        assert len(slack.uploads) == 4
        for _, message, _ in slack.posts:
            public = json.dumps([message['text'], message['blocks']], ensure_ascii=False)
            assert not any(word in public for word in ('구독', '재연', '미검증', '해시', 'receipt'))

    store = make_gold(demo.enrollment)
    release = store.read_committed(demo.target)
    assert release is not None and store.read_registered(METRIC) == release
    assert store.read_registered(LEGACY_METRIC) is None
    assert all(call.args[1] == release for call in read_categories.call_args_list)
    assert admin.execute(sql.SQL("""
        SELECT mart_name, metric_id, category_column, committed_version, registered_version FROM {}
    """).format(sql.Identifier(demo.enrollment.gold_target, "stage2_category_state"))).fetchone() == (
        MART, METRIC, CATEGORY, release.version, release.version,
    )
    assert admin.execute(sql.SQL("""
        SELECT mart_name, metric_id, committed_version, registered_version FROM {}
    """).format(sql.Identifier(demo.enrollment.gold_target, "stage2_state"))).fetchone() == (
        LEGACY_MART, LEGACY_METRIC, None, None,
    )
    published = admin.execute(sql.SQL("""
        SELECT day, category, total FROM {} WHERE version = %s ORDER BY day, category
    """).format(sql.Identifier(demo.enrollment.gold_target, "stage2_category_daily")), (release.version,)).fetchall()
    assert tuple((day.isoformat(), category, total) for day, category, total in published) == (
        _source_points(admin, ("day", CATEGORY))
    )
    read_daily.assert_not_called()
    send_rows.assert_not_called()
    assert len(source_connections) == source_connect_count
    assert [json.loads(call.prompt)["request"] for call in model.requests] == [turn["request"] for turn in turns]
    assert all(call.repair_for is None for call in model.requests)
