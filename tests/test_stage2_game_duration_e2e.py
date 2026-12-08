"""Compare approved game duration publications with a PostgreSQL oracle."""

import json
from dataclasses import asdict, replace
from datetime import date
from decimal import Decimal

import psycopg
import pytest
from psycopg.rows import dict_row

from _locks import HeldLock
from db_explorer import stage2_silver
from generalization.source_v2.stage2_daily_duration import DailyDurationPlan, DurationMeasure
from lake_io.local import LocalBackend
from lake_io.policy import DatasetPolicy, fault_dataset
from nl_mart.approval import Action, Status
from nl_mart.local_publication import LocalMartStore
from nl_mart.slack_user_gate import CurrentPermission, Permission, SlackUserGate
from nl_mart.stage2_grouped_publication import Stage2GroupedCard, Stage2GroupedPublication
from test_stage2_demo_e2e import ACTOR, CONTEXT, OTHER_THREAD
from test_stage2_game_grouped_ratio_e2e import (  # noqa: F401 - shared registration and fixtures
    GAME_DAYS,
    RELATION,
    SOURCE_SQL,
    TIMEZONE,
    _register,
    game_handoff,
    grouped_postgres,
    postgres,
)


LEVEL_GROUPS = ("player_level",)
DURATION_NAME = "avg_duration_minutes"
LEVEL_SQL = """
    SELECT (started_at AT TIME ZONE 'Asia/Seoul')::date AS day,
           player_level,
           count(DISTINCT player_id) AS unique_users,
           count(*) AS play_count,
           count(ended_at) AS completed_count,
           round(avg(extract(epoch FROM ended_at - started_at)) / 60, 6) AS avg_duration_minutes
    FROM game_demo.play_sessions
    GROUP BY (started_at AT TIME ZONE 'Asia/Seoul')::date, player_level
    ORDER BY day, player_level
"""
DAILY_SQL = """
    SELECT (started_at AT TIME ZONE 'Asia/Seoul')::date AS day,
           count(DISTINCT player_id) AS unique_users,
           count(*) AS play_count,
           count(ended_at) AS completed_count,
           round(avg(extract(epoch FROM ended_at - started_at)) / 60, 6) AS avg_duration_minutes
    FROM game_demo.play_sessions
    GROUP BY 1
    ORDER BY day
"""


@pytest.fixture(scope="module")
def registered_game(game_handoff, tmp_path_factory):
    with _register(*game_handoff, tmp_path_factory.mktemp("game-duration")) as registration:
        yield registration


@pytest.fixture(scope="module")
def synthetic_level_sessions(grouped_postgres):
    admin, params = grouped_postgres
    admin.execute("CREATE DATABASE game_duration_edge")
    params = {**params, "dbname": "game_duration_edge"}
    with psycopg.connect(**params, user="postgres", autocommit=True) as edge:
        edge.execute("""
            SET TIME ZONE 'UTC';
            CREATE SCHEMA game_demo;
            CREATE TABLE game_demo.play_sessions (
                session_id bigint PRIMARY KEY,
                player_id bigint NOT NULL,
                player_level integer NOT NULL,
                started_at timestamptz NOT NULL,
                ended_at timestamptz
            );
            INSERT INTO game_demo.play_sessions (session_id, player_id, player_level, started_at, ended_at) VALUES
                (1, 1, 10, '2026-11-09 14:59+00', '2026-11-09 15:01+00'),
                (2, 1, 10, '2026-11-09 15:00+00', '2026-11-09 15:05+00'),
                (3, 1, 10, '2026-11-10 14:59+00', '2026-11-10 15:05+00'),
                (4, 2, 10, '2026-11-09 16:00+00', '2026-11-09 16:05+00'),
                (5, 3, 10, '2026-11-09 17:00+00', NULL),
                (6, 4, 20, '2026-11-09 18:00+00', NULL),
                (7, 4, 20, '2026-11-09 19:00+00', NULL)
        """, prepare=False)
        yield edge, params


def _oracle(admin, query):
    with admin.cursor(row_factory=dict_row) as cursor:
        return cursor.execute(query).fetchall()


def _publish_and_compare(registration, tmp_path, mart, group_columns, expected, monkeypatch):
    jobs, demo, source_connections = registration
    source_connect_count = len(source_connections)
    target = replace(demo.target, name=mart)
    gold_schema = demo.enrollment.gold_target
    plan = DailyDurationPlan(
        day_column="started_at",
        timezone=TIMEZONE,
        group_columns=group_columns,
        distinct_column="player_id",
        duration=DurationMeasure(
            name=DURATION_NAME, start_column="started_at", end_column="ended_at", unit="minutes",
        ),
    )
    batch = "e" * 64
    dataset = fault_dataset(batch, "eval")
    backend = LocalBackend(tmp_path / "lake", policy=DatasetPolicy("fault_test", batch))
    store = LocalMartStore(backend, dataset, HeldLock)
    gate = SlackUserGate(
        allowed_channels=(ACTOR.channel_id,),
        read_permission={ACTOR.user_id: CurrentPermission(Permission.QUERY_CREATE, True)}.get,
        write_usage=lambda event: None,
    )
    publisher = Stage2GroupedPublication(
        jobs=jobs, gate=gate, target=target, relation=RELATION, gold_schema=gold_schema, plan=plan, store=store,
    )
    projections = []
    read_grouped = stage2_silver.read_stage2_silver_grouped

    def record_projection(*args, **kwargs):
        projections.append(kwargs["columns"])
        return read_grouped(*args, **kwargs)

    monkeypatch.setattr(stage2_silver, "read_stage2_silver_grouped", record_projection)

    card = publisher.prepare(CONTEXT)
    assert isinstance(card, Stage2GroupedCard), card
    assert (card.target, card.gold_schema, card.provenance, card.plan) == (
        target, gold_schema, demo.provenance, plan,
    )
    assert card.silver_sha256 == demo.enrollment.source.silver_identity
    assert store.manifest(target) is None
    wrong_thread = replace(CONTEXT, thread_id=OTHER_THREAD)
    assert publisher.create(card.token, wrong_thread, Action.CREATE).status == Status.UNAPPROVED
    assert store.manifest(target) is None
    assert projections == []

    outcome = publisher.create(card.token, CONTEXT, Action.CREATE)
    assert outcome.status == Status.PUBLISHED, outcome
    active = store.manifest(target)
    assert active is not None
    assert publisher.create(card.token, CONTEXT, Action.CREATE).status == Status.UNAPPROVED
    assert store.manifest(target) == active
    assert projections == [("started_at", *group_columns, "player_id", "ended_at")]
    assert len(source_connections) == source_connect_count

    with backend.reading("game-duration-e2e", dataset, target.partition, verify=True) as (manifest, files):
        assert manifest == active
        artifacts = {file.name: file for file in files}
        assert artifacts.keys() == {"settings.json", "result.bin"}
        settings = json.loads(artifacts["settings.json"].read_bytes())
        assert settings["target"] == asdict(target)
        assert settings["gold_schema"] == gold_schema
        assert settings["source"] == asdict(card.provenance)
        assert settings["plan"] == json.loads(json.dumps({**asdict(plan), "kind": "daily_duration"}))
        assert settings["plan_digest"] == card.plan_digest
        assert settings["receipt"]["silver_sha256"] == card.silver_sha256
        published = json.loads(artifacts["result.bin"].read_bytes())

    assert published == [
        {
            "day": row["day"].isoformat(),
            **{column: row[column] for column in group_columns},
            "unique_users": row["unique_users"],
            "play_count": row["play_count"],
            DURATION_NAME: format(row[DURATION_NAME], ".6f") if row[DURATION_NAME] is not None else None,
        }
        for row in expected
    ]


@pytest.mark.skipif(not SOURCE_SQL, reason="set STAGE2_GAME_SOURCE_SQL to the game handoff SQL")
@pytest.mark.parametrize(("mart", "group_columns", "query"), [
    pytest.param("dm_level_activity", LEVEL_GROUPS, LEVEL_SQL, id="level"),
    pytest.param("dm_daily_activity", (), DAILY_SQL, id="daily"),
])
def test_game_duration_approved_publication(game_handoff, registered_game, tmp_path, mart, group_columns, query, monkeypatch):
    expected = _oracle(game_handoff[0], query)
    assert tuple(dict.fromkeys(row["day"] for row in expected)) == GAME_DAYS
    assert any(row["play_count"] > row["completed_count"] for row in expected)
    _publish_and_compare(registered_game, tmp_path, mart, group_columns, expected, monkeypatch)


def test_game_duration_incomplete_groups(synthetic_level_sessions, tmp_path, monkeypatch):
    expected = _oracle(synthetic_level_sessions[0], LEVEL_SQL)
    groups = {(row["day"], row["player_level"]): row for row in expected}
    mixed = groups[date(2026, 11, 10), 10]
    assert (mixed["unique_users"], mixed["play_count"], mixed["completed_count"]) == (3, 4, 3)
    assert mixed[DURATION_NAME] == Decimal("5.333333")
    incomplete = groups[date(2026, 11, 10), 20]
    assert (incomplete["unique_users"], incomplete["play_count"], incomplete["completed_count"]) == (1, 2, 0)
    assert incomplete[DURATION_NAME] is None

    with _register(*synthetic_level_sessions, tmp_path) as registration:
        _publish_and_compare(registration, tmp_path, "dm_level_activity", LEVEL_GROUPS, expected, monkeypatch)
