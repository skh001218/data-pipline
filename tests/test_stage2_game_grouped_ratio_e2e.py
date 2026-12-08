"""Compare active grouped-ratio publications with a direct PostgreSQL oracle."""

from contextlib import closing, contextmanager
from dataclasses import asdict, replace
from datetime import date
from decimal import Decimal
import json
from pathlib import Path
from types import SimpleNamespace

import psycopg
import pytest
from psycopg.rows import dict_row

from _locks import HeldLock
from db_explorer.source_admin import SourceAdmin
from db_explorer.source_store import SourceStore
from db_explorer.targets import TargetRegistry
from generalization.source_v2.stage2_grouped_ratio import GroupedDailyPlan, GroupedRatio
from lake_io.local import LocalBackend
from lake_io.policy import DatasetPolicy, fault_dataset
from nl_mart.approval import Action, Status
from nl_mart.local_publication import LocalMartStore
from nl_mart.slack_user_gate import CurrentPermission, Permission, SlackUserGate
from nl_mart.stage2_grouped_publication import Stage2GroupedCard, Stage2GroupedPublication
from test_stage2_demo_e2e import ACTOR, CONTEXT, OTHER_THREAD, _submit_source
from test_stage2_game_source_e2e import SOURCE_SQL
from test_stage2_gold_store import postgres  # noqa: F401 - pinned disposable PostgreSQL


RELATION = "game_demo.play_sessions"
MART = "dm_content_performance"
TIMEZONE = "Asia/Seoul"
RATIO_FIELDS = ("success_rate", "abandonment_rate")
GAME_DAYS = tuple(date(2026, 11, day) for day in (1, 2, 3, 8, 9, 10))
READER = "stage2_grouped_ratio_reader"

GROUPED_SQL = """
    WITH grouped AS (
        SELECT (started_at AT TIME ZONE 'Asia/Seoul')::date AS day,
               game_mode, stage_id,
               count(DISTINCT player_id) AS unique_users,
               count(ended_at) AS ended_count,
               count(*) FILTER (WHERE ended_at IS NOT NULL AND result = 'SUCCESS') AS success_rate_numerator,
               count(*) FILTER (WHERE ended_at IS NOT NULL AND result = 'QUIT') AS abandonment_rate_numerator
        FROM game_demo.play_sessions
        GROUP BY 1, 2, 3
    )
    SELECT *, round(success_rate_numerator::numeric / nullif(ended_count, 0), 6) AS success_rate,
              round(abandonment_rate_numerator::numeric / nullif(ended_count, 0), 6) AS abandonment_rate
    FROM grouped
    ORDER BY day, game_mode COLLATE "C", stage_id COLLATE "C"
"""


@pytest.fixture(scope="module")
def grouped_postgres(postgres):
    admin, _ = postgres
    assert admin.execute("SELECT inet_server_addr(), current_setting('listen_addresses')").fetchone() == (None, "")
    admin.execute("CREATE ROLE stage2_grouped_ratio_reader LOGIN")
    admin.execute("ALTER ROLE stage2_grouped_ratio_reader SET default_transaction_read_only = on")
    admin.execute("ALTER ROLE stage2_grouped_ratio_reader SET TIME ZONE 'UTC'")
    return postgres


@pytest.fixture(scope="module")
def game_handoff(grouped_postgres):
    admin, params = grouped_postgres
    source_sql = Path(SOURCE_SQL)
    assert source_sql.is_absolute(), "STAGE2_GAME_SOURCE_SQL must be an absolute path"
    admin.execute(source_sql.read_bytes(), prepare=False)
    admin.execute("SET TIME ZONE 'UTC'")
    return admin, params


@pytest.fixture(scope="module")
def synthetic_sessions(grouped_postgres):
    admin, params = grouped_postgres
    admin.execute("CREATE DATABASE grouped_ratio_edge")
    params = {**params, "dbname": "grouped_ratio_edge"}
    with psycopg.connect(**params, user="postgres", autocommit=True) as edge:
        edge.execute("""
            SET TIME ZONE 'UTC';
            CREATE SCHEMA game_demo;
            CREATE TABLE game_demo.play_sessions (
                session_id bigint PRIMARY KEY,
                player_id bigint NOT NULL,
                started_at timestamptz NOT NULL,
                ended_at timestamptz,
                game_mode varchar(30) NOT NULL,
                stage_id varchar(30) NOT NULL,
                result varchar(20)
            );
            INSERT INTO game_demo.play_sessions VALUES
                (1, 1, '2026-11-09 15:00+00', '2026-11-09 15:05+00', 'solo', 'stage-1', 'SUCCESS'),
                (2, 1, '2026-11-10 14:59+00', '2026-11-10 15:05+00', 'solo', 'stage-1', 'QUIT'),
                (3, 2, '2026-11-09 16:00+00', '2026-11-09 16:05+00', 'solo', 'stage-1', 'FAIL'),
                (4, 3, '2026-11-09 17:00+00', NULL, 'solo', 'stage-1', NULL),
                (5, 4, '2026-11-09 18:00+00', NULL, 'solo', 'stage-2', NULL),
                (6, 4, '2026-11-09 19:00+00', NULL, 'solo', 'stage-2', NULL),
                (7, 1, '2026-11-09 20:00+00', '2026-11-09 20:05+00', 'team', 'stage-1', 'QUIT'),
                (8, 1, '2026-11-09 14:59+00', '2026-11-09 15:01+00', 'solo', 'stage-1', 'SUCCESS')
        """, prepare=False)
        yield edge, params


def _oracle(admin):
    with admin.cursor(row_factory=dict_row) as cursor:
        return cursor.execute(GROUPED_SQL).fetchall()


@contextmanager
def _register(admin, params, tmp_path):
    pytest.importorskip("pyiceberg.catalog.sql")
    admin.execute("GRANT USAGE ON SCHEMA game_demo TO stage2_grouped_ratio_reader")
    admin.execute("GRANT SELECT ON game_demo.play_sessions TO stage2_grouped_ratio_reader")

    target = {"engine": "postgresql", "host": "game-grouped.fixture.invalid", "port": params["port"],
              "database": params["dbname"], "tls": "disable"}
    connection = {**target, "username": READER, "password": "fixture-unix-socket"}
    registry = TargetRegistry([dict(target, id="game-grouped", name="Game grouped ratios", tab="operational")])
    source_connections = []

    def connect_source(selected, user, password):
        assert selected == registry.resolve("game-grouped")
        assert (user, password) == (READER, connection["password"])
        source_connections.append(selected.id)
        conn = psycopg.connect(**params, user=user)
        return SimpleNamespace(connection=conn, close=conn.close)

    load_root = tmp_path / "loads"
    load_root.mkdir()
    sources = SourceStore(tmp_path / "registry.sqlite", tmp_path / "credential.key")
    (count,) = admin.execute("SELECT count(*) FROM game_demo.play_sessions").fetchone()
    table = SimpleNamespace(schema="game_demo", table="play_sessions", relation=RELATION, mart=MART,
                            values=range(count))
    with closing(SourceAdmin(registry, connect_source, store=sources, load_root=load_root)) as source_admin:
        def submit(method, path, actor, session, payload):
            if path.endswith(("/validate", "/connect")):
                (selection,) = payload["tables"]
                payload = {**payload, "tables": [{**selection, "keyColumn": "session_id"}]}
            return source_admin(method, path, actor, session, payload)

        jobs = source_admin._jobs
        demo = _submit_source(submit, jobs, connection, table)
        yield jobs, demo, source_connections


def _publish_and_compare(source, tmp_path, expected):
    plan = GroupedDailyPlan("started_at", TIMEZONE, ("game_mode", "stage_id"), "player_id", "ended_at", (
        GroupedRatio("success_rate", "result", "SUCCESS"),
        GroupedRatio("abandonment_rate", "result", "QUIT"),
    ))
    batch = "e" * 64
    dataset = fault_dataset(batch, "eval")
    backend = LocalBackend(tmp_path / "lake", policy=DatasetPolicy("fault_test", batch))
    store = LocalMartStore(backend, dataset, HeldLock)
    gate = SlackUserGate(
        allowed_channels=(ACTOR.channel_id,),
        read_permission={ACTOR.user_id: CurrentPermission(Permission.QUERY_CREATE, True)}.get,
        write_usage=lambda event: None,
    )

    with _register(*source, tmp_path) as (jobs, demo, source_connections):
        target, gold_schema = demo.target, demo.enrollment.gold_target
        source_connect_count = len(source_connections)
        publisher = Stage2GroupedPublication(
            jobs=jobs, gate=gate, target=target, relation=RELATION, gold_schema=gold_schema, plan=plan, store=store,
        )
        card = publisher.prepare(CONTEXT)
        assert isinstance(card, Stage2GroupedCard), card
        assert (card.target, card.gold_schema, card.provenance, card.plan) == (
            target, gold_schema, demo.provenance, plan,
        )
        assert card.silver_sha256 == demo.enrollment.source.silver_identity
        wrong_thread = replace(CONTEXT, thread_id=OTHER_THREAD)
        assert publisher.create(card.token, wrong_thread, Action.CREATE).status == Status.UNAPPROVED
        assert store.manifest(target) is None

        outcome = publisher.create(card.token, CONTEXT, Action.CREATE)
        assert outcome.status == Status.PUBLISHED, outcome
        active = store.manifest(target)
        assert active is not None
        assert publisher.create(card.token, CONTEXT, Action.CREATE).status == Status.UNAPPROVED
        assert store.manifest(target) == active
        assert len(source_connections) == source_connect_count

        with backend.reading("grouped-ratio-e2e", dataset, target.partition, verify=True) as (manifest, files):
            assert manifest == active
            artifacts = {file.name: file for file in files}
            assert artifacts.keys() == {"settings.json", "result.bin"}
            settings = json.loads(artifacts["settings.json"].read_bytes())
            assert settings["target"] == asdict(target)
            assert settings["gold_schema"] == gold_schema
            assert settings["source"] == asdict(card.provenance)
            assert settings["plan"] == json.loads(json.dumps(asdict(card.plan)))
            assert settings["plan_digest"] == card.plan_digest
            assert settings["receipt"]["silver_sha256"] == card.silver_sha256
            published = json.loads(artifacts["result.bin"].read_bytes())

    assert published == [
        {**row, "day": row["day"].isoformat(),
         **{name: str(row[name]) if row[name] is not None else None for name in RATIO_FIELDS}}
        for row in expected
    ]


@pytest.mark.skipif(not SOURCE_SQL, reason="set STAGE2_GAME_SOURCE_SQL to the game handoff SQL")
def test_game_grouped_ratio_approved_publication(game_handoff, tmp_path):
    expected = _oracle(game_handoff[0])
    assert tuple(dict.fromkeys(row["day"] for row in expected)) == GAME_DAYS
    _publish_and_compare(game_handoff, tmp_path, expected)


def test_game_grouped_ratio_incomplete_group(synthetic_sessions, tmp_path):
    expected = _oracle(synthetic_sessions[0])
    assert [tuple(row.values()) for row in expected] == [
        (date(2026, 11, 9), "solo", "stage-1", 1, 1, 1, 0, Decimal("1.000000"), Decimal("0.000000")),
        (date(2026, 11, 10), "solo", "stage-1", 3, 3, 1, 1, Decimal("0.333333"), Decimal("0.333333")),
        (date(2026, 11, 10), "solo", "stage-2", 1, 0, 0, 0, None, None),
        (date(2026, 11, 10), "team", "stage-1", 1, 1, 0, 1, Decimal("0.000000"), Decimal("1.000000")),
    ]
    _publish_and_compare(synthetic_sessions, tmp_path, expected)
