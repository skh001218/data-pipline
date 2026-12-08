"""Check approved Stage 2 game counts against the untouched PostgreSQL handoff."""

from contextlib import closing
from dataclasses import replace
from datetime import date
import json
import re
from types import SimpleNamespace
from unittest.mock import Mock

import psycopg
import pytest
from psycopg import sql
from psycopg.rows import dict_row

from db_explorer import stage2_silver
from db_explorer.source_admin import SourceAdmin
from db_explorer.source_store import SourceStore
from db_explorer.targets import TargetRegistry
from generalization.source_v2 import stage2_daily_aggregate
from generalization.source_v2.stage2_daily_aggregate import Stage2Measure
from nl_mart.approval import Action, Status
from nl_mart.data_pipline_design import DesignReview
from nl_mart.offline_adapter import RawResponse, ScriptedAdapter
from nl_mart.slack_user_gate import CurrentPermission, Permission, SlackUserGate
from nl_mart.stage2_gold_store import Stage2GoldStore, create_stage2_gold_store, provision_stage2_gold_store
from nl_mart.stage2_query import QueryStatus
from nl_mart.stage2_service import Stage2CreateCard, Stage2QueryCard, Stage2Service
from test_stage2_demo_e2e import ACTOR, CONTEXT, OTHER_THREAD, QUERY_CONTEXT, _submit_source
from test_stage2_game_source_e2e import (  # noqa: F401 - reuse the handoff fixture and env gate
    TIMEZONE, game_source, pytestmark,
)
from test_stage2_gold_store import postgres  # noqa: F401 - disposable Unix-socket fixture


START = date(2026, 11, 1)
END = date(2026, 11, 10)
EXPECTED_DAU = dict(zip(
    (date(2026, 11, day) for day in (1, 2, 3, 8, 9, 10)), (2, 4, 2, 1, 2, 4), strict=True,
))
PLAY_COUNTS_SQL = """
    SELECT (started_at AT TIME ZONE 'Asia/Seoul')::date AS day,
           COUNT(DISTINCT player_id) AS dau, COUNT(*) AS plays
    FROM game_demo.play_sessions
    GROUP BY day ORDER BY day
"""
PAYER_COUNTS_SQL = """
    SELECT (purchased_at AT TIME ZONE 'Asia/Seoul')::date AS day,
           COUNT(DISTINCT player_id) AS payers
    FROM game_demo.purchases
    WHERE payment_status = 'COMPLETED'
    GROUP BY day ORDER BY day
"""


def test_game_count_sql_oracle(game_source):
    admin, _ = game_source
    plays = admin.execute(PLAY_COUNTS_SQL).fetchall()
    assert {day: dau for day, dau, _ in plays} == EXPECTED_DAU
    assert sum(count for _, _, count in plays) == 18
    assert any(dau < count for _, dau, count in plays)
    assert dict(admin.execute(PAYER_COUNTS_SQL).fetchall()) == dict(zip(
        EXPECTED_DAU, (2, 1, 1, 1, 1, 2), strict=True,
    ))


@pytest.fixture(scope="module")
def game_count_admin(game_source, tmp_path_factory):
    pytest.importorskip("pyiceberg.catalog.sql")
    admin, params = game_source
    username = "stage2_game_count_reader"
    admin.execute(sql.SQL("CREATE ROLE {} LOGIN").format(sql.Identifier(username)))
    admin.execute(sql.SQL("ALTER ROLE {} SET default_transaction_read_only = on").format(sql.Identifier(username)))
    admin.execute(sql.SQL("ALTER ROLE {} SET TIME ZONE 'UTC'").format(sql.Identifier(username)))
    admin.execute(sql.SQL("GRANT USAGE ON SCHEMA game_demo TO {}").format(sql.Identifier(username)))
    admin.execute(sql.SQL("GRANT SELECT ON game_demo.play_sessions, game_demo.purchases TO {}").format(
        sql.Identifier(username),
    ))

    target = {"engine": "postgresql", "host": "game-counts.fixture.invalid", "port": params["port"],
              "database": params["dbname"], "tls": "disable"}
    connection = {**target, "username": username, "password": "fixture-unix-socket"}
    registry = TargetRegistry([dict(target, id="game-counts", name="Game counts", tab="operational")])
    source_connections = []

    def connect_source(selected, user, password):
        assert selected == registry.resolve("game-counts")
        assert (user, password) == (username, connection["password"])
        source_connections.append(selected.id)
        conn = psycopg.connect(**params, user=user)
        return SimpleNamespace(connection=conn, close=conn.close)

    directory = tmp_path_factory.mktemp("stage2-game-counts")
    store = SourceStore(directory / "registry.sqlite", directory / "credential.key")
    load_root = directory / "loads"
    load_root.mkdir()
    with closing(SourceAdmin(registry, connect_source, store=store, load_root=load_root)) as source_admin:
        yield source_admin, connection, source_connections


def _register_source(source_admin, connection, table, key_column):
    def submit_with_game_key(method, path, actor, session, payload):
        if path.endswith(("/validate", "/connect")):
            (selection,) = payload["tables"]
            payload = {**payload, "tables": [{**selection, "keyColumn": key_column}]}
        return source_admin(method, path, actor, session, payload)

    return _submit_source(submit_with_game_key, source_admin._jobs, connection, table)


def _provision_count_gold(admin, params, demo, measure_names):
    schema = sql.Identifier(demo.enrollment.gold_target)
    state, versions, daily = (
        sql.Identifier(demo.enrollment.gold_target, table)
        for table in ("stage2_state", "stage2_versions", "stage2_daily")
    )
    reader, writer = (sql.Identifier(demo.gold_role(access)) for access in ("reader", "writer"))
    for role in (reader, writer):
        admin.execute(sql.SQL("CREATE ROLE {} LOGIN").format(role))
    admin.execute(sql.SQL("CREATE SCHEMA {} AUTHORIZATION stage2_provisioner").format(schema))
    provision_stage2_gold_store(
        demo.enrollment, target=demo.target, metric_id=demo.metric, measure_names=measure_names,
        connect=lambda: psycopg.connect(**params, user="stage2_provisioner"),
    )
    admin.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}, {}").format(schema, reader, writer))
    admin.execute(sql.SQL("GRANT SELECT ON {}, {}, {} TO {}").format(state, versions, daily, reader))
    admin.execute(sql.SQL("GRANT SELECT ON {}, {} TO {}").format(state, versions, writer))
    admin.execute(sql.SQL("GRANT INSERT ON {}, {} TO {}").format(versions, daily, writer))
    admin.execute(sql.SQL("GRANT UPDATE (committed_version, registered_version) ON {} TO {}").format(
        state, writer,
    ))


@pytest.mark.parametrize("table, key, timestamp, mart, oracle, filter_policy", [
    pytest.param("play_sessions", "session_id", "started_at", "dm_daily_activity", PLAY_COUNTS_SQL, {},
                 id="dau-and-plays"),
    pytest.param("purchases", "purchase_id", "purchased_at", "dm_daily_payers", PAYER_COUNTS_SQL,
                 {"filter_column": "payment_status", "filter_value": "COMPLETED"}, id="completed-payers"),
])
def test_game_counts_approved_publication_and_query(
    game_source, game_count_admin, monkeypatch, table, key, timestamp, mart, oracle, filter_policy,
):
    if table == "play_sessions":
        measures = (Stage2Measure("dau", "count_distinct", "player_id"), Stage2Measure("plays", "count"))
    else:
        measures = (Stage2Measure("payers", "count_distinct", "player_id"),)
    measure_names = tuple(measure.name for measure in measures)

    admin, params = game_source
    source_admin, connection, source_connections = game_count_admin
    source_ids = admin.execute(sql.SQL("SELECT player_id, {} FROM {}").format(
        sql.Identifier(key), sql.Identifier("game_demo", table),
    )).fetchall()
    source = SimpleNamespace(schema="game_demo", table=table, relation=f"game_demo.{table}",
                             mart=mart, values=source_ids)
    demo = _register_source(source_admin, connection, source, key)
    source_connect_count = len(source_connections)
    _provision_count_gold(admin, params, demo, measure_names)
    with admin.cursor(row_factory=dict_row) as cursor:
        expected = cursor.execute(oracle).fetchall()
    if table == "play_sessions":
        assert {row["day"]: row["dau"] for row in expected} == EXPECTED_DAU

    gold_opens, sent = [], []

    def open_gold(enrollment):
        assert enrollment == demo.enrollment
        gold_opens.append(enrollment)
        return create_stage2_gold_store(
            enrollment, target=demo.target, metric_id=demo.metric, measure_names=measure_names,
            connect_read=lambda: psycopg.connect(**params, user=demo.gold_role("reader")),
            connect_write=lambda: psycopg.connect(**params, user=demo.gold_role("writer")),
        )

    read_silver = Mock(wraps=stage2_silver.read_stage2_silver_counts)
    aggregate = Mock(wraps=stage2_daily_aggregate.prepare_stage2_daily_counts)
    read_gold = Mock(wraps=Stage2GoldStore.read_rows)

    def read_rows(store, release, start, end):
        return read_gold(store, release, start, end)

    monkeypatch.setattr(stage2_silver, "read_stage2_silver_counts", read_silver)
    monkeypatch.setattr(stage2_daily_aggregate, "prepare_stage2_daily_counts", aggregate)
    monkeypatch.setattr(Stage2GoldStore, "read_rows", read_rows)
    gate = SlackUserGate(
        allowed_channels=(ACTOR.channel_id,),
        read_permission={ACTOR.user_id: CurrentPermission(Permission.QUERY_CREATE, True)}.get,
        write_usage=lambda event: None,
    )
    request = f"Create daily {' and '.join(measure_names)} from {source.relation}"
    query_request = f"Show daily {' and '.join(measure_names)} from {START} through {END}"
    model = ScriptedAdapter([
        RawResponse(json.dumps({
            "route": "operator", "interpretation": request, "definitions": {},
            "marts": [{"name": mart, "op": "aggregate", "grains": ["day"], "measures": list(measure_names)}],
        })),
        RawResponse(json.dumps({"metric": demo.metric, "start": START.isoformat(), "end": END.isoformat()})),
    ])
    service = Stage2Service(
        jobs=source_admin._jobs, gate=gate, target=demo.target, metric_id=demo.metric,
        relation=source.relation, date_column=timestamp, measures=measures,
        gold_schema=demo.enrollment.gold_target, open_gold=open_gold, model=model,
        send_rows=lambda context, rows: sent.append((context, list(rows))),
        explorer_url="https://explorer.fixture.invalid/", timezone=TIMEZONE, **filter_policy,
    )

    review = service.start_design(request, CONTEXT)
    assert isinstance(review.detail, DesignReview) and review.detail.kind == "examples", review
    assert review.model_output() == {"status": "review_required"}
    draft = service.follow_design(review.continuation, {"example_calculation": "confirm"}, CONTEXT)
    assert draft.model_output() == {"status": "draft_validated"}
    create_card = service.prepare_create(draft, CONTEXT, selected_filter_value=filter_policy.get("filter_value"))
    assert isinstance(create_card, Stage2CreateCard), create_card
    assert (create_card.relation, create_card.date_column, create_card.timezone) == (source.relation, timestamp, TIMEZONE)
    assert create_card.measures == measures
    assert (create_card.filter_column, create_card.filter_value) == (
        filter_policy.get("filter_column"), filter_policy.get("filter_value"),
    )
    assert service.create(create_card.token, replace(CONTEXT, thread_id=OTHER_THREAD), Action.CREATE).status == (
        Status.UNAPPROVED
    )
    read_silver.assert_not_called()
    aggregate.assert_not_called()
    assert gold_opens == sent == []

    publication = service.create(create_card.token, CONTEXT, Action.CREATE)
    assert publication.status == Status.PUBLISHED, publication
    read_silver.assert_called_once()
    aggregate.assert_called_once()
    policy = aggregate.call_args.kwargs
    assert (policy["date_column"], policy["timezone"], policy["measures"]) == (timestamp, TIMEZONE, measures)
    assert (policy["filter_column"], policy["filter_value"]) == (create_card.filter_column, create_card.filter_value)
    assert sent == []
    store = open_gold(demo.enrollment)
    release = store.read_committed(demo.target)
    assert release is not None and store.read_registered(demo.metric) == release
    gold_rows = admin.execute(sql.SQL("SELECT day, counts FROM {} WHERE version = %s ORDER BY day").format(
        sql.Identifier(demo.enrollment.gold_target, "stage2_daily"),
    ), (release.version,)).fetchall()
    assert gold_rows == [(row["day"], [row[name] for name in measure_names]) for row in expected]

    query_card = service.start_query(query_request, QUERY_CONTEXT)
    assert isinstance(query_card, Stage2QueryCard), query_card
    assert (query_card.metric, query_card.start, query_card.end, query_card.timezone) == (
        demo.metric, START, END, TIMEZONE,
    )
    opens_before_view = len(gold_opens)
    assert service.view(query_card.token, replace(QUERY_CONTEXT, thread_id=OTHER_THREAD)) == QueryStatus.UNCONFIRMED
    assert len(gold_opens) == opens_before_view
    read_gold.assert_not_called()
    assert sent == []
    assert service.view(query_card.token, QUERY_CONTEXT) == QueryStatus.SENT
    read_gold.assert_called_once()
    assert sent == [(QUERY_CONTEXT, expected)]
    assert len(source_connections) == source_connect_count

    assert [json.loads(call.prompt)["request"] for call in model.requests] == [request, query_request]
    private_ids = {value for row in source_ids for value in row}
    results = {row[name] for row in expected for name in measure_names}
    for call in model.requests:
        assert all(re.search(rf"\b{value}\b", call.prompt) is None for value in private_ids | results)
        assert all(status not in call.prompt for status in ("COMPLETED", "CANCELED", "REFUNDED"))
