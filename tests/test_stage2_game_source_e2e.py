"""Run the supplied game handoff through an isolated Stage 2 demo."""

from contextlib import closing
from dataclasses import replace
from datetime import date
from decimal import Decimal
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sqlite3
from types import SimpleNamespace
from unittest.mock import Mock

import psycopg
import pytest
from psycopg import sql

from db_explorer.source_admin import SourceAdmin
from db_explorer.source_store import SourceStore
from db_explorer.stage2_source import resolve_stage2_source
from db_explorer.targets import TargetRegistry
from nl_mart import stage2_service
from nl_mart.approval import Action, Outcome, Status
from nl_mart.data_pipline_design import DesignReview
from nl_mart.offline_adapter import RawResponse, ScriptedAdapter
from nl_mart.slack_user_gate import CurrentPermission, Permission, SlackUserGate
from nl_mart.stage2_gold_store import create_stage2_gold_store
from nl_mart.stage2_query import QueryStatus
from nl_mart.stage2_service import Stage2CreateCard, Stage2QueryCard, Stage2Service
from test_stage2_demo_e2e import (
    ACTOR, CONTEXT, OTHER_THREAD, QUERY_CONTEXT, _gold_state, _provision_gold, _submit_source,
)
from test_stage2_gold_store import postgres  # noqa: F401 - shared pytest fixture


SOURCE_SQL = os.environ.get("STAGE2_GAME_SOURCE_SQL")
pytestmark = pytest.mark.skipif(not SOURCE_SQL, reason="set STAGE2_GAME_SOURCE_SQL to the game handoff SQL")

TIMEZONE = "Asia/Seoul"
STATUS_COLUMN = "payment_status"
SELECTED_STATUS = "COMPLETED"
EXPECTED_DAILY = [(date(2026, 11, day), total) for day, total in (
    (1, 6600), (2, 11000), (3, 2200), (8, 5500), (9, 11000), (10, 11000),
)]


@pytest.fixture(scope="module")
def game_source(postgres):
    admin, params = postgres
    assert admin.execute("SELECT inet_server_addr(), current_setting('listen_addresses')").fetchone() == (None, "")
    admin.execute(Path(SOURCE_SQL).read_bytes(), prepare=False)
    admin.execute("SET TIME ZONE 'UTC'")
    return admin, params


def _completed_daily(admin):
    return admin.execute("""
        SELECT (purchased_at AT TIME ZONE %s)::date AS day, SUM(paid_amount)
        FROM game_demo.purchases
        WHERE payment_status = %s
        GROUP BY day ORDER BY day
    """, (TIMEZONE, SELECTED_STATUS)).fetchall()


def _status_totals(admin):
    return dict(admin.execute("""
        SELECT payment_status, SUM(paid_amount) FROM game_demo.purchases GROUP BY payment_status
    """).fetchall())


def test_game_source_postgres_oracle(game_source):
    admin, _ = game_source
    assert admin.execute("""
        SELECT (SELECT count(*) FROM game_demo.players),
               (SELECT count(*) FROM game_demo.play_sessions),
               (SELECT count(*) FROM game_demo.purchases)
    """).fetchone() == (6, 18, 10)
    assert _completed_daily(admin) == EXPECTED_DAILY
    assert _status_totals(admin) == {"CANCELED": 1100, "COMPLETED": 47300, "REFUNDED": 11000}


@pytest.fixture(scope="module")
def registered_game(game_source, tmp_path_factory):
    pytest.importorskip("pyiceberg.catalog.sql")
    admin, params = game_source
    admin.execute("CREATE ROLE stage2_source_reader LOGIN")
    admin.execute("ALTER ROLE stage2_source_reader SET default_transaction_read_only = on")
    admin.execute("ALTER ROLE stage2_source_reader SET TIME ZONE 'UTC'")
    admin.execute("GRANT USAGE ON SCHEMA game_demo TO stage2_source_reader")
    admin.execute("GRANT SELECT ON game_demo.purchases TO stage2_source_reader")

    connection = {
        "engine": "postgresql", "host": "stage2-game.invalid", "port": params["port"],
        "database": params["dbname"], "username": "stage2_source_reader",
        "password": "fixture-unix-socket", "tls": "disable",
    }
    target = {key: connection[key] for key in ("engine", "host", "port", "database", "tls")}
    registry = TargetRegistry([dict(target, id="stage2-game", name="Stage 2 game source", tab="operational")])
    source_connections = []

    def connect_source(selected, username, password):
        assert selected == registry.resolve("stage2-game")
        assert (username, password) == (connection["username"], connection["password"])
        source_connections.append(selected.id)
        conn = psycopg.connect(**params, user=username)
        return SimpleNamespace(connection=conn, close=conn.close)

    source_rows = admin.execute("""
        SELECT row_to_json(p)::text FROM game_demo.purchases AS p ORDER BY purchase_id
    """).fetchall()
    purchases = SimpleNamespace(
        schema="game_demo", table="purchases", relation="game_demo.purchases", day="purchased_at",
        amount="paid_amount", mart="dm_daily_payment", values=source_rows,
    )
    directory = tmp_path_factory.mktemp("stage2-game")
    store = SourceStore(directory / "registry.sqlite", directory / "credential.key")
    load_root = directory / "loads"
    load_root.mkdir()
    with closing(SourceAdmin(registry, connect_source, store=store, load_root=load_root)) as source_admin:
        def submit_with_purchase_key(method, path, actor, session, payload):
            # The shared demo helper uses row_id for its own tables.
            if path.endswith(("/validate", "/connect")):
                (table,) = payload["tables"]
                payload = {**payload, "tables": [{**table, "keyColumn": "purchase_id"}]}
            return source_admin(method, path, actor, session, payload)

        jobs = source_admin._jobs
        demo = _submit_source(submit_with_purchase_key, jobs, connection, purchases)
        _provision_gold(admin, params, demo)
        yield jobs, demo, source_connections


def _assert_purchase_first_load(jobs, demo):
    from pyiceberg.catalog.sql import SqlCatalog
    from sqlalchemy.engine import URL

    resolved = resolve_stage2_source(
        jobs.store, source_id=demo.target.source_id, relation=demo.table.relation,
        load_root=jobs.directory, first_load=jobs.read_first_load_evidence,
    )
    assert resolved.provenance == demo.provenance
    artifacts = resolved.artifacts
    assert sha256(artifacts.silver_database.read_bytes()).hexdigest() == demo.enrollment.source.silver_identity
    with SqlCatalog(
        artifacts.bronze_catalog_name, uri=URL.create("sqlite", database=str(artifacts.bronze_catalog)),
        **{"py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO"},
    ) as catalog:
        bronze = catalog.load_table(artifacts.bronze_identifier)
        assert bronze.current_snapshot() is not None
        bronze_rows = sorted((row["row_number"], row["source_key"], row["payload"])
                             for row in bronze.scan().to_arrow().to_pylist())
    assert artifacts.silver_table == "relation_1"
    with closing(sqlite3.connect(artifacts.silver_database.as_uri() + "?mode=ro", uri=True)) as silver:
        silver_rows = silver.execute(
            "SELECT row_number, source_key, payload FROM relation_1 ORDER BY row_number",
        ).fetchall()
    assert silver_rows == bronze_rows
    expected_rows = [json.loads(payload, parse_float=Decimal) for (payload,) in demo.table.values]
    loaded_rows = []
    for ordinal, (row_number, key, payload) in enumerate(bronze_rows, start=1):
        row = json.loads(payload, parse_float=Decimal)
        assert row_number == ordinal
        assert json.loads(key) == {"purchase_id": row["purchase_id"]}
        loaded_rows.append(row)
    assert sorted(loaded_rows, key=lambda row: row["purchase_id"]) == expected_rows
    return artifacts


def test_game_source_approved_publication_and_query(game_source, registered_game, monkeypatch):
    admin, params = game_source
    jobs, demo, source_connections = registered_game
    artifacts = _assert_purchase_first_load(jobs, demo)
    source_connect_count = len(source_connections)
    expected = _completed_daily(admin)
    assert expected == EXPECTED_DAILY
    statuses = _status_totals(admin)
    start, end = expected[0][0], expected[-1][0]

    aggregate = Mock(wraps=stage2_service.prepare_stage2_daily_aggregate)
    read_silver = Mock(wraps=stage2_service.read_stage2_silver)
    monkeypatch.setattr(stage2_service, "prepare_stage2_daily_aggregate", aggregate)
    monkeypatch.setattr(stage2_service, "read_stage2_silver", read_silver)
    gold_opens, sent = [], []

    def open_gold(enrollment):
        assert enrollment == demo.enrollment
        gold_opens.append(enrollment)
        return create_stage2_gold_store(
            enrollment, target=demo.target, metric_id=demo.metric,
            connect_read=lambda: psycopg.connect(**params, user=demo.gold_role("reader")),
            connect_write=lambda: psycopg.connect(**params, user=demo.gold_role("writer")),
        )

    def send_rows(context, rows):
        sent.append((context, list(rows)))

    gate = SlackUserGate(
        allowed_channels=(ACTOR.channel_id,),
        read_permission={ACTOR.user_id: CurrentPermission(Permission.QUERY_CREATE, True)}.get,
        write_usage=lambda event: None,
    )

    def service(model, filter_value):
        return Stage2Service(
            jobs=jobs, gate=gate, target=demo.target, metric_id=demo.metric, relation=demo.table.relation,
            date_column=demo.table.day, measure_column=demo.table.amount, gold_schema=demo.enrollment.gold_target,
            open_gold=open_gold, model=model, send_rows=send_rows, explorer_url="https://explorer.fixture.invalid/",
            timezone=TIMEZONE, filter_column=STATUS_COLUMN, filter_value=filter_value,
        )

    request = "Total paid_amount by purchase day from game_demo.purchases"
    query_request = f"Show daily purchase revenue from {start} through {end}"
    design_response = RawResponse(json.dumps({
        "route": "operator", "interpretation": request, "definitions": {},
        "marts": [{"name": demo.target.name, "op": "aggregate", "grains": ["day"], "measures": ["sum_paid_amount"]}],
    }))
    model = ScriptedAdapter([design_response, RawResponse(json.dumps({
        "metric": demo.metric, "start": start.isoformat(), "end": end.isoformat(),
    }))])

    def review_draft(stage2):
        review = stage2.start_design(request, CONTEXT)
        assert isinstance(review.detail, DesignReview)
        assert review.detail.kind == "examples"
        assert review.model_output() == {"status": "review_required"}
        draft = stage2.follow_design(review.continuation, {"example_calculation": "confirm"}, CONTEXT)
        assert draft.model_output() == {"status": "draft_validated"}
        return draft

    absent = SELECTED_STATUS.lower()
    assert absent not in statuses
    absent_model = ScriptedAdapter([design_response])
    invalid_service = service(absent_model, absent)
    assert invalid_service.prepare_create(review_draft(invalid_service), CONTEXT) == Outcome(Status.INVALID)

    stage2 = service(model, SELECTED_STATUS)
    draft = review_draft(stage2)
    assert stage2.prepare_create(draft, CONTEXT, selected_filter_value=absent) == Outcome(Status.INVALID)

    def assert_card(card, selected):
        assert isinstance(card, Stage2CreateCard)
        assert (card.source_id, card.source_version, card.relation, card.gold_schema) == (
            demo.provenance.source_id, demo.provenance.version, demo.table.relation, demo.enrollment.gold_target,
        )
        assert (card.timezone, card.filter_column, card.filter_value) == (TIMEZONE, STATUS_COLUMN, selected)
        assert sorted(card.filter_choices) == sorted(statuses)

    initial = stage2.prepare_create(draft, CONTEXT)
    assert_card(initial, SELECTED_STATUS)
    canceled = stage2.prepare_create(draft, CONTEXT, selected_filter_value="CANCELED")
    assert_card(canceled, "CANCELED")
    approved = stage2.prepare_create(draft, CONTEXT, selected_filter_value=SELECTED_STATUS)
    assert_card(approved, SELECTED_STATUS)
    assert initial.draft_digest != canceled.draft_digest
    assert canceled.draft_digest != approved.draft_digest
    assert len({initial.token, canceled.token, approved.token}) == 3
    # Try the original card after returning to its status to check the binding was replaced.
    for stale in (initial, canceled):
        assert stage2.create(stale.token, CONTEXT, Action.CREATE).status in (Status.CHANGED, Status.UNAPPROVED)
    assert stage2.create(approved.token, replace(CONTEXT, thread_id=OTHER_THREAD), Action.CREATE).status == (
        Status.UNAPPROVED
    )
    read_silver.assert_not_called()
    aggregate.assert_not_called()
    assert gold_opens == sent == []
    assert _gold_state(admin, demo) == ((None, None), 0, 0)

    publication = stage2.create(approved.token, CONTEXT, Action.CREATE)
    assert publication.status == Status.PUBLISHED, publication
    assert stage2.create(approved.token, CONTEXT, Action.CREATE).status == Status.UNAPPROVED
    read_silver.assert_called_once()
    assert read_silver.call_args.args == (artifacts,)
    aggregate.assert_called_once()
    aggregate_policy = aggregate.call_args.kwargs
    assert (aggregate_policy["timezone"], aggregate_policy["filter_column"], aggregate_policy["filter_value"]) == (
        approved.timezone, approved.filter_column, approved.filter_value,
    )
    assert _gold_state(admin, demo) == ((1, 1), 1, len(expected))

    store = open_gold(demo.enrollment)
    release = store.read_committed(demo.target)
    assert release is not None and store.read_registered(demo.metric) == release
    published = admin.execute(sql.SQL("SELECT day, total FROM {} WHERE version = %s ORDER BY day").format(
        sql.Identifier(demo.enrollment.gold_target, "stage2_daily"),
    ), (release.version,)).fetchall()
    assert published == expected
    assert sum(total for _, total in published) == 47300

    query_card = stage2.start_query(query_request, QUERY_CONTEXT)
    assert isinstance(query_card, Stage2QueryCard)
    assert (query_card.metric, query_card.start, query_card.end, query_card.timezone) == (
        demo.metric, start, end, TIMEZONE,
    )
    assert sent == []
    assert stage2.view(query_card.token, QUERY_CONTEXT) == QueryStatus.SENT
    assert sent == [(QUERY_CONTEXT, [{"day": day, "total": total} for day, total in expected])]
    assert len(source_connections) == source_connect_count

    assert [json.loads(call.prompt)["request"] for call in model.requests] == [request, query_request]
    result_totals = {int(total) for _, total in expected} | {47300}
    for call in (*model.requests, *absent_model.requests):
        assert all(status.casefold() not in call.prompt.casefold() for status in statuses)
        for total in result_totals:
            assert re.search(rf"\b{total}\b", call.prompt) is None
