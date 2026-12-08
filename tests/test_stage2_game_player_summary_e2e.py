"""Compare approved player summaries with independent PostgreSQL aggregates."""

from contextlib import closing, contextmanager
from dataclasses import asdict, replace
from datetime import UTC
from decimal import Decimal
import json
from pathlib import Path
from time import monotonic, sleep
from types import SimpleNamespace
from unittest.mock import Mock

import psycopg
import pytest
from psycopg.rows import dict_row

from _locks import HeldLock
from db_explorer import stage2_silver
from db_explorer.source_admin import SourceAdmin
from db_explorer.source_store import SourceStore
from db_explorer.targets import TargetRegistry
from generalization.source_v2.stage2_preaggregate_join import JoinBranch, JoinMeasure, JoinPlan
from lake_io.local import LocalBackend
from lake_io.policy import DatasetPolicy, fault_dataset
from nl_mart.approval import Action, Status
from nl_mart.local_publication import LocalMartStore, MartTarget
from nl_mart.slack_user_gate import CurrentPermission, Permission, SlackUserGate
from nl_mart.stage2_join_publication import Stage2JoinCard, Stage2JoinPublication
from test_stage2_demo_e2e import ACTOR, CONTEXT, OTHER_THREAD
from test_stage2_game_source_e2e import SOURCE_SQL
from test_stage2_gold_store import postgres  # noqa: F401 - shared Unix-only fixture


TABLE_KEYS = {"players": "player_id", "play_sessions": "session_id", "purchases": "purchase_id"}
READER = "stage2_player_summary_reader"
PLAN = JoinPlan(
    anchor_relation="game_demo.players",
    anchor_key="player_id",
    attributes=("joined_at",),
    branches=(
        JoinBranch(
            relation="game_demo.play_sessions",
            foreign_key="player_id",
            group_key=("player_id",),
            measures=(
                JoinMeasure("last_played_at", "max_timestamp", "started_at"),
                JoinMeasure("play_count", "count"),
                JoinMeasure("total_finished_play_seconds", "sum_elapsed_seconds", "started_at", "ended_at"),
            ),
        ),
        JoinBranch(
            relation="game_demo.purchases",
            foreign_key="player_id",
            group_key=("player_id",),
            measures=(JoinMeasure("total_paid_amount", "sum", "paid_amount"), JoinMeasure("payment_count", "count")),
            filter_column="payment_status",
            filter_value="COMPLETED",
        ),
    ),
)

# PostgreSQL translation of the handoff's §5.2.
PLAYER_SUMMARY_SQL = """
    WITH play_summary AS (
        SELECT player_id, max(started_at) AS last_played_at, count(*) AS play_count,
               sum(extract(epoch FROM ended_at - started_at)) AS total_play_seconds
        FROM game_demo.play_sessions
        GROUP BY player_id
    ), payment_summary AS (
        SELECT player_id, sum(paid_amount) AS total_paid_amount, count(*) AS payment_count
        FROM game_demo.purchases
        WHERE payment_status = 'COMPLETED'
        GROUP BY player_id
    )
    SELECT p.player_id, p.joined_at, s.last_played_at,
           coalesce(s.play_count, 0) AS play_count,
           coalesce(s.total_play_seconds, 0) AS total_finished_play_seconds,
           coalesce(b.total_paid_amount, 0) AS total_paid_amount,
           coalesce(b.payment_count, 0) AS payment_count
    FROM game_demo.players AS p
    LEFT JOIN play_summary AS s USING (player_id)
    LEFT JOIN payment_summary AS b USING (player_id)
    ORDER BY p.player_id
"""


@pytest.fixture(scope="module")
def summary_postgres(postgres):
    admin, _ = postgres
    assert admin.execute("SELECT inet_server_addr(), current_setting('listen_addresses')").fetchone() == (None, "")
    admin.execute(f"CREATE ROLE {READER} LOGIN")
    admin.execute(f"ALTER ROLE {READER} SET default_transaction_read_only = on")
    admin.execute(f"ALTER ROLE {READER} SET TIME ZONE 'UTC'")
    return postgres


@pytest.fixture(scope="module")
def game_handoff(summary_postgres):
    admin, _ = summary_postgres
    source_sql = Path(SOURCE_SQL)
    assert source_sql.is_absolute(), "STAGE2_GAME_SOURCE_SQL must be an absolute path"
    admin.execute(source_sql.read_bytes(), prepare=False)
    return summary_postgres


@pytest.fixture(scope="module")
def counterexample(summary_postgres):
    admin, params = summary_postgres
    admin.execute("CREATE DATABASE player_summary_edge")
    params = {**params, "dbname": "player_summary_edge"}
    with psycopg.connect(**params, user="postgres", autocommit=True) as edge:
        edge.execute("""
            CREATE SCHEMA game_demo;
            CREATE TABLE game_demo.players (player_id bigint PRIMARY KEY, joined_at timestamptz NOT NULL);
            CREATE TABLE game_demo.play_sessions (
                session_id bigint PRIMARY KEY,
                player_id bigint NOT NULL REFERENCES game_demo.players,
                started_at timestamptz NOT NULL,
                ended_at timestamptz,
                stage_id text NOT NULL
            );
            CREATE TABLE game_demo.purchases (
                purchase_id bigint PRIMARY KEY,
                player_id bigint NOT NULL REFERENCES game_demo.players,
                paid_amount numeric(24, 6) NOT NULL,
                payment_status text NOT NULL
            );
            INSERT INTO game_demo.players VALUES
                (1, '2026-11-01 09:00+09'), (2, '2026-11-02 09:00+09'), (3, '2026-11-03 09:00+09');
            INSERT INTO game_demo.play_sessions VALUES
                (1, 1, '2026-11-09 16:00+09', '2026-11-09 16:02:00.125+09', 'first'),
                (2, 1, '2026-11-09 17:00+09', '2026-11-09 17:03+09', 'second'),
                (3, 1, '2026-11-09 18:00+09', NULL, 'second'),
                (4, 3, '2026-11-09 19:00+09', NULL, 'first');
            INSERT INTO game_demo.purchases VALUES
                (1, 1, 1000.000001, 'COMPLETED'),
                (2, 1, 1000.000001, 'COMPLETED'),
                (3, 1, 9999.00, 'REFUNDED'),
                (4, 3, 9999.00, 'CANCELED');
        """, prepare=False)
        yield edge, params


def _submit_source(source_admin, connection):
    def request(method, action, payload):
        return source_admin(method, f"/api/admin/sources/{action}", "fixture-admin", "fixture-session", payload)

    status, probe = request("POST", "probe", {"connection": connection})
    assert status == 200, probe
    status, discovered = request("POST", "discover", {"probeId": probe["probeId"]})
    assert status == 200, discovered
    object_ids = {obj["name"]: obj["id"] for obj in discovered["objects"]
                  if obj["schema"] == "game_demo" and obj["name"] in TABLE_KEYS}
    assert object_ids.keys() == TABLE_KEYS.keys()

    payload = {
        "name": "Player summary fixture",
        "probeId": probe["probeId"],
        "tables": [
            {"objectId": object_ids[table], "mode": "snapshot", "keyColumn": key, "timeColumn": None}
            for table, key in TABLE_KEYS.items()
        ],
        "relations": [
            {
                "fromObjectId": object_ids[child], "fromColumn": "player_id",
                "toObjectId": object_ids["players"], "toColumn": "player_id",
                "definition": "The player who owns this event",
            }
            for child in ("play_sessions", "purchases")
        ],
        "terms": [],
    }
    status, validation = request("POST", "validate", payload)
    assert status == 200, validation
    status, submission = request("POST", "connect", {**payload, **validation})
    assert status == 202, submission

    deadline = monotonic() + 20
    while True:
        status, progress = request("GET", f"job/{submission['jobId']}", {})
        assert status == 200, progress
        if progress["status"] not in ("queued", "running"):
            break
        assert monotonic() < deadline, progress
        sleep(0.02)
    assert progress["status"] == "succeeded", progress
    assert {(row["schema"], row["table"]) for row in progress["counts"]} == {
        ("game_demo", table) for table in TABLE_KEYS
    }
    assert all(row["source"] == row["bronze"] == row["silver"] for row in progress["counts"])
    return object_ids, submission["jobId"]


@pytest.fixture(scope="module")
def registered_counterexample(counterexample, tmp_path_factory):
    with _register(counterexample, tmp_path_factory.mktemp("summary-edge")) as registration:
        yield registration


@contextmanager
def _register(source, directory):
    pytest.importorskip("pyiceberg.catalog.sql")
    admin, params = source
    assert Path(params["host"]).is_absolute() and params.get("hostaddr", "") == ""
    admin.execute(f"GRANT USAGE ON SCHEMA game_demo TO {READER}")
    admin.execute(f"GRANT SELECT ON game_demo.players, game_demo.play_sessions, game_demo.purchases TO {READER}")
    target = {"engine": "postgresql", "host": "game-summary.fixture.invalid", "port": params["port"],
              "database": params["dbname"], "tls": "disable"}
    connection = {**target, "username": READER, "password": "fixture-unix-socket"}
    registry = TargetRegistry([dict(target, id="game-summary", name="Game player summary", tab="operational")])
    source_connections = []

    def connect_source(selected, user, password):
        assert selected == registry.resolve("game-summary")
        assert (user, password) == (READER, connection["password"])
        source_connections.append(selected.id)
        conn = psycopg.connect(**params, user=user)
        return SimpleNamespace(connection=conn, close=conn.close)

    load_root = directory / "loads"
    load_root.mkdir()
    sources = SourceStore(directory / "registry.sqlite", directory / "credential.key")
    with closing(SourceAdmin(registry, connect_source, store=sources, load_root=load_root)) as source_admin:
        object_ids, job_id = _submit_source(source_admin, connection)
        (version,) = sources.latest()
        assert sources.load_state(version.source_id, version.version) == "active"
        assert version.config["relations"] == [
            {
                "from": {"objectId": object_ids[child], "column": "player_id"},
                "to": {"objectId": object_ids["players"], "column": "player_id"},
                "definition": "The player who owns this event",
            }
            for child in ("play_sessions", "purchases")
        ]
        yield SimpleNamespace(jobs=source_admin._jobs, version=version, job_id=job_id,
                              object_ids=object_ids, source_connections=source_connections)


def _publication(registration, tmp_path, monkeypatch, plan=PLAN):
    batch = "e" * 64
    dataset = fault_dataset(batch, "eval")
    backend = LocalBackend(tmp_path / "lake", policy=DatasetPolicy("fault_test", batch))
    store = LocalMartStore(backend, dataset, HeldLock)
    publish = Mock(wraps=store.publish)
    monkeypatch.setattr(store, "publish", publish)
    gate = SlackUserGate(
        allowed_channels=(ACTOR.channel_id,),
        read_permission={ACTOR.user_id: CurrentPermission(Permission.QUERY_CREATE, True)}.get,
        write_usage=lambda event: None,
    )
    source_id = registration.version.source_id
    target = MartTarget(source_id, "dm_player_summary")
    publisher = Stage2JoinPublication(
        jobs=registration.jobs, gate=gate, target=target, gold_schema=f"gold_{source_id}", plan=plan, store=store,
    )
    project = Mock(wraps=stage2_silver.read_stage2_silver_grouped)
    monkeypatch.setattr(stage2_silver, "read_stage2_silver_grouped", project)
    read_silver = Mock(wraps=stage2_silver._read_bytes)
    monkeypatch.setattr(stage2_silver, "_read_bytes", read_silver)
    return SimpleNamespace(publisher=publisher, backend=backend, dataset=dataset, target=target,
                           store=store, publish=publish, project=project, read_silver=read_silver)


def _oracle(admin):
    with admin.cursor(row_factory=dict_row) as cursor:
        return cursor.execute(PLAYER_SUMMARY_SQL).fetchall()


def _assert_rows(published, expected):
    assert len(published) == len(expected)
    for actual, row in zip(sorted(published, key=lambda row: row["player_id"]), expected, strict=True):
        expected_json = dict(row)
        for field in ("player_id", "play_count", "payment_count"):
            assert type(actual[field]) is int
        for field in ("joined_at", "last_played_at"):
            timestamp = row[field]
            expected_json[field] = None if timestamp is None else timestamp.astimezone(UTC).isoformat()
        for field in ("total_paid_amount", "total_finished_play_seconds"):
            # SQL extract(epoch) and the engine may use different decimal scales.
            value = actual[field]
            assert isinstance(value, str) or (type(value) is int and row[field] == 0 and value == 0)
            assert Decimal(value) == row[field]
            expected_json[field] = value
        assert actual == expected_json


def _assert_no_publication(harness):
    harness.project.assert_not_called()
    harness.read_silver.assert_not_called()
    harness.publish.assert_not_called()
    assert harness.store.manifest(harness.target) is None


def _publish_and_compare(registration, tmp_path, monkeypatch, expected):
    harness = _publication(registration, tmp_path, monkeypatch)
    connection_count = len(registration.source_connections)
    card = harness.publisher.prepare(CONTEXT)
    assert isinstance(card, Stage2JoinCard), card
    assert (card.target, card.gold_schema, card.plan) == (harness.target, f"gold_{harness.target.source_id}", PLAN)
    _assert_no_publication(harness)

    wrong_thread = replace(CONTEXT, thread_id=OTHER_THREAD)
    assert harness.publisher.create(card.token, wrong_thread, Action.CREATE).status == Status.UNAPPROVED
    _assert_no_publication(harness)

    outcome = harness.publisher.create(card.token, CONTEXT, Action.CREATE)
    assert outcome.status == Status.PUBLISHED, outcome
    active = harness.store.manifest(harness.target)
    assert active is not None
    assert harness.publisher.create(card.token, CONTEXT, Action.CREATE).status == Status.UNAPPROVED
    assert harness.store.manifest(harness.target) == active
    harness.publish.assert_called_once()
    assert len(registration.source_connections) == connection_count

    with harness.backend.reading("player-summary-e2e", harness.dataset, harness.target.partition,
                                 verify=True) as (manifest, files):
        assert manifest == active
        artifacts = {file.name: file for file in files}
        assert artifacts.keys() == {"settings.json", "result.bin"}
        settings = json.loads(artifacts["settings.json"].read_bytes())
        assert settings["target"] == asdict(harness.target)
        assert settings["gold_schema"] == card.gold_schema
        for field, value in json.loads(json.dumps(asdict(PLAN))).items():
            assert settings["plan"][field] == value
        assert settings["plan_digest"] == card.plan_digest
        assert settings["snapshot_id"] == card.snapshot_id
        assert settings["receipt"]["job_directory"] == registration.job_id
        assert settings["receipt"]["silver_sha256"] == card.silver_sha256
        expected_members = {f"game_demo.{table}": object_id for table, object_id in registration.object_ids.items()}
        assert {source.relation: source.object_id for source in card.sources} == expected_members
        members = settings["receipt"]["members"]
        assert len(members) == len(expected_members)
        assert {member["source"]["relation"]: member["source"] for member in members} == {
            source.relation: asdict(source) for source in card.sources
        }
        published = json.loads(artifacts["result.bin"].read_bytes())
    _assert_rows(published, expected)

    assert harness.project.call_count == 3
    assert {frozenset(call.kwargs["columns"]) for call in harness.project.call_args_list} == {
        frozenset(("player_id", "joined_at")),
        frozenset(("session_id", "player_id", "started_at", "ended_at")),
        frozenset(("purchase_id", "player_id", "payment_status", "paid_amount")),
    }


@pytest.mark.skipif(not SOURCE_SQL, reason="set STAGE2_GAME_SOURCE_SQL to the game handoff SQL")
def test_game_player_summary_approved_publication(game_handoff, tmp_path, monkeypatch):
    expected = _oracle(game_handoff[0])
    assert len(expected) == 6
    assert sum(row["play_count"] for row in expected) == 18
    assert sum(row["total_paid_amount"] for row in expected) == Decimal("47300.00")
    assert any(
        row["last_played_at"] is None and
        row["play_count"] == row["total_finished_play_seconds"] == row["total_paid_amount"] == row["payment_count"] == 0
        for row in expected
    )
    with _register(game_handoff, tmp_path) as registration:
        _publish_and_compare(registration, tmp_path, monkeypatch, expected)


def test_player_summary_avoids_raw_join_fanout(counterexample, registered_counterexample, tmp_path, monkeypatch):
    admin, _ = counterexample
    raw = admin.execute("""
        SELECT count(*), sum(extract(epoch FROM s.ended_at - s.started_at)), sum(b.paid_amount)
        FROM game_demo.play_sessions AS s
        JOIN game_demo.purchases AS b USING (player_id)
        WHERE s.player_id = 1 AND b.payment_status = 'COMPLETED'
    """).fetchone()
    assert raw == (6, Decimal("600.250"), Decimal("6000.000006"))

    expected = _oracle(admin)
    active, inactive, unfinished = expected
    assert (active["play_count"], active["total_finished_play_seconds"],
            active["payment_count"], active["total_paid_amount"]) == (
        3, Decimal("300.125"), 2, Decimal("2000.000002"),
    )
    assert inactive["last_played_at"] is None and inactive["play_count"] == inactive["payment_count"] == 0
    assert unfinished["last_played_at"] is not None
    assert (unfinished["play_count"], unfinished["total_finished_play_seconds"], unfinished["payment_count"],
            unfinished["total_paid_amount"]) == (1, 0, 0, 0)
    _publish_and_compare(registered_counterexample, tmp_path, monkeypatch, expected)


def test_player_summary_rejects_extra_group_key(registered_counterexample, tmp_path, monkeypatch):
    sessions, purchases = PLAN.branches
    plan = replace(PLAN, branches=(replace(sessions, group_key=("player_id", "stage_id")), purchases))
    harness = _publication(registered_counterexample, tmp_path, monkeypatch, plan)
    assert harness.publisher.prepare(CONTEXT).status == Status.INVALID
    _assert_no_publication(harness)


def test_player_summary_rejects_tampered_member_digest(registered_counterexample, tmp_path, monkeypatch):
    registration = registered_counterexample
    harness = _publication(registration, tmp_path, monkeypatch)
    card = harness.publisher.prepare(CONTEXT)
    assert isinstance(card, Stage2JoinCard), card
    _assert_no_publication(harness)

    update_digest = """
        UPDATE source_first_load_receipts SET silver_sha256 = ?
        WHERE source_id = ? AND version = ? AND object_id = ? AND silver_sha256 = ?
    """
    version = registration.version
    member = (version.source_id, version.version, registration.object_ids["purchases"])
    tampered = "0" * 64 if card.silver_sha256 != "0" * 64 else "1" * 64
    with closing(registration.jobs.store._connect()) as connection:
        with connection:
            assert connection.execute(update_digest, (tampered, *member, card.silver_sha256)).rowcount == 1
        try:
            assert harness.publisher.create(card.token, CONTEXT, Action.CREATE).status == Status.CHANGED
        finally:
            with connection:
                assert connection.execute(update_digest, (card.silver_sha256, *member, tampered)).rowcount == 1
    _assert_no_publication(harness)


def test_player_summary_rechecks_silver_before_commit(registered_counterexample, tmp_path, monkeypatch):
    registration = registered_counterexample
    harness = _publication(registration, tmp_path, monkeypatch)
    card = harness.publisher.prepare(CONTEXT)
    assert isinstance(card, Stage2JoinCard), card
    _assert_no_publication(harness)
    silver = registration.jobs.directory / registration.job_id / "silver.sqlite"
    original = silver.read_bytes()

    def change_silver_at_publish(*args, **kwargs):
        # The projected rows were valid, but those bytes must still be current at commit.
        silver.write_bytes(original + b"fixture-change-before-commit")
        try:
            return LocalMartStore.publish(harness.store, *args, **kwargs)
        finally:
            silver.write_bytes(original)

    harness.publish.side_effect = change_silver_at_publish
    assert harness.publisher.create(card.token, CONTEXT, Action.CREATE).status == Status.CHANGED
    assert harness.project.call_count == 3
    harness.publish.assert_called_once()
    assert harness.store.manifest(harness.target) is None
