"""Compare approved game cohort retention with independent PostgreSQL results."""

from contextlib import closing
from dataclasses import replace
from datetime import UTC, datetime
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
from generalization.source_v2.stage2_cohort_retention import RetentionPlan
from lake_io.local import LocalBackend
from lake_io.policy import DatasetPolicy, fault_dataset
from nl_mart import stage2_retention_publication
from nl_mart.approval import Action, Status
from nl_mart.local_publication import LocalMartStore, MartTarget
from nl_mart.slack_user_gate import CurrentPermission, Permission, SlackUserGate
from nl_mart.stage2_retention_publication import Stage2RetentionCard, Stage2RetentionPublication
from test_stage2_demo_e2e import ACTOR, CONTEXT, OTHER_THREAD
from test_stage2_game_source_e2e import SOURCE_SQL
from test_stage2_gold_store import postgres  # noqa: F401 - shared Unix-only fixture


pytestmark = pytest.mark.skipif(not SOURCE_SQL, reason="set STAGE2_GAME_SOURCE_SQL to the game handoff SQL")

TABLE_KEYS = {"players": "player_id", "play_sessions": "session_id"}
READER = "stage2_game_retention_reader"
PLAN = RetentionPlan(
    cohort_relation="game_demo.players",
    cohort_key="player_id",
    cohort_timestamp="joined_at",
    activity_relation="game_demo.play_sessions",
    activity_key="player_id",
    activity_timestamp="started_at",
    timezone="Asia/Seoul",
    offsets=(1, 7),
)
OBSERVED = "2026-11-10T12:30:00+00:00"
# The handoff's scenario time is later than the last stored session start.
EXPLICIT = "2026-11-10T21:35:00+09:00"
BEFORE_NOV_9_RETURN = "2026-11-09T19:59:59+09:00"
AT_NOV_9_RETURN = "2026-11-09T20:00:00+09:00"
NOV_10_MIDNIGHT = "2026-11-10T00:00:00+09:00"

FULL_COUNTS = (
    ("2026-11-01", 1, 2, 2),
    ("2026-11-01", 7, 2, 1),
    ("2026-11-02", 1, 2, 1),
    ("2026-11-02", 7, 2, 2),
    ("2026-11-03", 1, 2, 0),
    ("2026-11-03", 7, 2, 1),
)
BEFORE_NOV_9_COUNTS = (*FULL_COUNTS[:3], ("2026-11-02", 7, 2, 1), FULL_COUNTS[4])
BEFORE_NOV_10_COUNTS = (*FULL_COUNTS[:5], ("2026-11-03", 7, 2, 0))

RETENTION_SQL = """
    WITH settings AS (
        SELECT %(zone)s::text AS zone,
               coalesce(%(cutoff)s::timestamptz,
                        (SELECT max(started_at) FROM game_demo.play_sessions)) AS cutoff
    ), offsets AS (
        SELECT unnest(%(offsets)s::int[]) AS elapsed_days
    ), signups AS (
        SELECT player_id, (joined_at AT TIME ZONE zone)::date AS signup_day
        FROM game_demo.players CROSS JOIN settings
        WHERE joined_at <= cutoff
    ), visits AS (
        SELECT DISTINCT player_id, (started_at AT TIME ZONE zone)::date AS visit_day
        FROM game_demo.play_sessions CROSS JOIN settings
        WHERE started_at <= cutoff
    ), counts AS (
        SELECT signup_day, elapsed_days,
               count(DISTINCT signups.player_id) AS signup_count,
               count(DISTINCT visits.player_id) AS returning_count
        FROM signups CROSS JOIN offsets CROSS JOIN settings
        LEFT JOIN visits ON visits.player_id = signups.player_id
                        AND visits.visit_day = signup_day + elapsed_days
        WHERE signup_day + elapsed_days <= (cutoff AT TIME ZONE zone)::date
        GROUP BY signup_day, elapsed_days
    )
    SELECT signup_day, elapsed_days, signup_count, returning_count,
           round(returning_count::numeric / signup_count, 6) AS retention
    FROM counts
    ORDER BY signup_day, elapsed_days
"""


def _submit_source(source_admin, connection):
    def request(method, path, payload, expected_status):
        status, result = source_admin(method, f"/api/admin/sources/{path}", "fixture-admin", "fixture-session", payload)
        assert status == expected_status, result
        return result

    probe = request("POST", "probe", {"connection": connection}, 200)
    discovered = request("POST", "discover", {"probeId": probe["probeId"]}, 200)
    object_ids = {
        obj["name"]: obj["id"] for obj in discovered["objects"]
        if obj["schema"] == "game_demo" and obj["name"] in TABLE_KEYS
    }
    assert object_ids.keys() == TABLE_KEYS.keys()
    payload = {
        "name": "Game retention fixture",
        "probeId": probe["probeId"],
        "tables": [
            {"objectId": object_ids[table], "mode": "snapshot", "keyColumn": key, "timeColumn": None}
            for table, key in TABLE_KEYS.items()
        ],
        "relations": [{
            "fromObjectId": object_ids["play_sessions"], "fromColumn": "player_id",
            "toObjectId": object_ids["players"], "toColumn": "player_id",
            "definition": "The player who started this play session",
        }],
        "terms": [],
    }
    validation = request("POST", "validate", payload, 200)
    submission = request("POST", "connect", {**payload, **validation}, 202)
    job_id = submission["jobId"]

    deadline = monotonic() + 20
    while True:
        progress = request("GET", f"job/{job_id}", {}, 200)
        if progress["status"] not in ("queued", "running"):
            break
        assert monotonic() < deadline, progress
        sleep(0.02)
    assert progress["status"] == "succeeded", progress
    assert {(row["schema"], row["table"]): row["source"] for row in progress["counts"]} == {
        ("game_demo", "players"): 6,
        ("game_demo", "play_sessions"): 18,
    }
    assert all(row["source"] == row["bronze"] == row["silver"] for row in progress["counts"])
    return job_id


@pytest.fixture(scope="module")
def registered_game(postgres, tmp_path_factory):
    pytest.importorskip("pyiceberg.catalog.sql")
    admin, params = postgres
    assert Path(params["host"]).is_absolute() and params.get("hostaddr", "") == ""
    assert admin.execute("SELECT inet_server_addr(), current_setting('listen_addresses')").fetchone() == (None, "")
    source_sql = Path(SOURCE_SQL)
    assert source_sql.is_absolute(), "STAGE2_GAME_SOURCE_SQL must be an absolute path"
    admin.execute(source_sql.read_bytes(), prepare=False)
    admin.execute(f"CREATE ROLE {READER} LOGIN")
    admin.execute(f"ALTER ROLE {READER} SET default_transaction_read_only = on")
    admin.execute(f"ALTER ROLE {READER} SET TIME ZONE 'UTC'")
    admin.execute(f"GRANT USAGE ON SCHEMA game_demo TO {READER}")
    admin.execute(f"GRANT SELECT ON game_demo.players, game_demo.play_sessions TO {READER}")

    target = {
        "engine": "postgresql", "host": "game-retention.fixture.invalid", "port": params["port"],
        "database": params["dbname"], "tls": "disable",
    }
    connection = {**target, "username": READER, "password": "fixture-unix-socket"}
    registry = TargetRegistry([dict(target, id="game-retention", name="Game retention", tab="operational")])
    source_connections = []

    def connect_source(selected, user, password):
        assert selected == registry.resolve("game-retention")
        assert (user, password) == (READER, connection["password"])
        source_connections.append(selected.id)
        conn = psycopg.connect(**params, user=user)
        return SimpleNamespace(connection=conn, close=conn.close)

    directory = tmp_path_factory.mktemp("retention-registration")
    load_root = directory / "loads"
    load_root.mkdir()
    sources = SourceStore(directory / "registry.sqlite", directory / "credential.key")
    with closing(SourceAdmin(registry, connect_source, store=sources, load_root=load_root)) as source_admin:
        job_id = _submit_source(source_admin, connection)
        (version,) = sources.latest()
        assert sources.load_state(version.source_id, version.version) == "active"
        jobs = source_admin._jobs
        snapshot = jobs.read_first_load_snapshot(version.source_id, (PLAN.cohort_relation, PLAN.activity_relation))
        assert snapshot is not None
        evidence, _ = snapshot
        first_load = evidence[0].result
        assert first_load.directory.name == job_id
        silver_tables = {row.table: row.target_table for row in first_load.relations}
        assert silver_tables.keys() == TABLE_KEYS.keys()
        yield SimpleNamespace(
            admin=admin, jobs=jobs, source_id=version.source_id, silver_tables=silver_tables,
            source_connections=source_connections,
        )


@pytest.fixture
def publication(registered_game, tmp_path, monkeypatch):
    batch = "e" * 64
    dataset = fault_dataset(batch, "eval")
    backend = LocalBackend(tmp_path / "lake", policy=DatasetPolicy("fault_test", batch))
    store = LocalMartStore(backend, dataset, HeldLock)
    gate = SlackUserGate(
        allowed_channels=(ACTOR.channel_id,),
        read_permission={ACTOR.user_id: CurrentPermission(Permission.QUERY_CREATE, True)}.get,
        write_usage=lambda event: None,
    )
    target = MartTarget(registered_game.source_id, "dm_retention")
    publisher = Stage2RetentionPublication(
        jobs=registered_game.jobs, gate=gate, target=target, gold_schema=f"gold_{registered_game.source_id}",
        plan=PLAN, store=store,
    )
    publish = Mock(wraps=store.publish)
    monkeypatch.setattr(store, "publish", publish)
    preview = Mock(wraps=stage2_silver.read_stage2_observed_timestamp)
    monkeypatch.setattr(stage2_silver, "read_stage2_observed_timestamp", preview)
    project = Mock(wraps=stage2_silver.read_stage2_silver_grouped)
    monkeypatch.setattr(stage2_silver, "read_stage2_silver_grouped", project)
    read_payloads = Mock(wraps=stage2_silver._verified_payloads)
    monkeypatch.setattr(stage2_silver, "_verified_payloads", read_payloads)
    compute = Mock(wraps=stage2_retention_publication.prepare_cohort_retention)
    monkeypatch.setattr(stage2_retention_publication, "prepare_cohort_retention", compute)

    return SimpleNamespace(
        publisher=publisher, store=store, target=target, backend=backend, dataset=dataset,
        publish=publish, preview=preview, project=project, read_payloads=read_payloads, compute=compute,
        silver_tables=registered_game.silver_tables,
    )


def _oracle(admin, cutoff, expected_counts):
    with admin.cursor(row_factory=dict_row) as cursor:
        rows = cursor.execute(
            RETENTION_SQL, {"zone": PLAN.timezone, "offsets": list(PLAN.offsets), "cutoff": cutoff},
        ).fetchall()
    for row in rows:
        row["signup_day"] = row["signup_day"].isoformat()
        row["retention"] = format(row["retention"], "f")
    assert tuple(
        (row["signup_day"], row["elapsed_days"], row["signup_count"], row["returning_count"])
        for row in rows
    ) == expected_counts
    return rows


def _assert_pending(publication):
    publication.project.assert_not_called()
    publication.compute.assert_not_called()
    publication.publish.assert_not_called()
    assert publication.store.manifest(publication.target) is None
    for call in publication.read_payloads.call_args_list:
        (artifacts,) = call.args
        assert artifacts.silver_table == publication.silver_tables["play_sessions"]
        assert call.kwargs["columns"] == ("started_at",)


def _prepare(publication, cutoff):
    prior_reads = publication.read_payloads.call_count
    prior_previews = publication.preview.call_count
    if cutoff is None:
        card = publication.publisher.prepare(CONTEXT)
    else:
        card = publication.publisher.prepare(CONTEXT, cutoff_override=cutoff)
    assert isinstance(card, Stage2RetentionCard), card
    assert card.plan == PLAN
    assert card.snapshot_id
    assert card.observed_at == OBSERVED
    assert card.cutoff_source == ("observed" if cutoff is None else "override")
    assert card.cutoff == (OBSERVED if cutoff is None else datetime.fromisoformat(cutoff).astimezone(UTC).isoformat())
    assert card.cutoff_local == ("2026-11-10T21:30:00+09:00" if cutoff is None else cutoff)
    assert publication.preview.call_count > prior_previews
    (artifacts,) = publication.preview.call_args.args
    assert artifacts.silver_table == publication.silver_tables["play_sessions"]
    assert publication.preview.call_args.kwargs["column"] == "started_at"
    assert publication.read_payloads.call_count > prior_reads
    _assert_pending(publication)
    return card


def _approve_and_compare(publication, card, expected):
    publisher = publication.publisher
    wrong_thread = replace(CONTEXT, thread_id=OTHER_THREAD)
    assert publisher.create(card.token, wrong_thread, Action.CREATE).status == Status.UNAPPROVED
    _assert_pending(publication)

    outcome = publisher.create(card.token, CONTEXT, Action.CREATE)
    assert outcome.status == Status.PUBLISHED, outcome
    active = publication.store.manifest(publication.target)
    assert active is not None
    assert publisher.create(card.token, CONTEXT, Action.CREATE).status == Status.UNAPPROVED
    assert publication.store.manifest(publication.target) == active
    publication.compute.assert_called_once()
    publication.publish.assert_called_once()
    assert publication.project.call_count == 2
    assert {
        (call.args[0].silver_table, frozenset(call.kwargs["columns"]))
        for call in publication.project.call_args_list
    } == {
        (publication.silver_tables["players"], frozenset(("player_id", "joined_at"))),
        (publication.silver_tables["play_sessions"], frozenset(("session_id", "player_id", "started_at"))),
    }

    with publication.backend.reading("game-retention-e2e", publication.dataset, publication.target.partition,
                                     verify=True) as (manifest, files):
        assert manifest == active
        artifacts = {file.name: file for file in files}
        assert artifacts.keys() == {"settings.json", "result.bin"}
        settings = json.loads(artifacts["settings.json"].read_bytes())
        assert settings["snapshot_id"] == card.snapshot_id
        for field in ("cutoff", "cutoff_source", "observed_at"):
            assert settings["plan"][field] == getattr(card, field)
        published = json.loads(artifacts["result.bin"].read_bytes())

    for row in published:
        for column in ("elapsed_days", "signup_count", "returning_count"):
            assert type(row[column]) is int
    assert sorted(published, key=lambda row: (row["signup_day"], row["elapsed_days"])) == expected


@pytest.mark.parametrize(
    ("cutoff", "expected_counts"),
    [
        pytest.param(None, FULL_COUNTS, id="observed"),
        pytest.param(EXPLICIT, FULL_COUNTS, id="explicit-2135"),
        pytest.param(BEFORE_NOV_9_RETURN, BEFORE_NOV_9_COUNTS, id="earlier-date-and-late-visit"),
        pytest.param(NOV_10_MIDNIGHT, BEFORE_NOV_10_COUNTS, id="local-midnight-before-return"),
    ],
)
def test_approved_game_retention(registered_game, publication, cutoff, expected_counts):
    connection_count = len(registered_game.source_connections)
    (observed,) = registered_game.admin.execute("SELECT max(started_at) FROM game_demo.play_sessions").fetchone()
    assert observed.astimezone(UTC).isoformat() == OBSERVED
    assert registered_game.admin.execute("""
        SELECT (p.joined_at AT TIME ZONE 'Asia/Seoul')::date::text, count(s.session_id)
        FROM game_demo.players p LEFT JOIN game_demo.play_sessions s USING (player_id)
        WHERE p.player_id = 1006 GROUP BY p.joined_at
    """).fetchone() == ("2026-11-03", 0)
    assert registered_game.admin.execute("""
        SELECT count(*) FROM game_demo.play_sessions WHERE player_id = 1001
          AND (started_at AT TIME ZONE 'Asia/Seoul')::date = DATE '2026-11-08'
    """).fetchone() == (2,)
    expected = _oracle(registered_game.admin, cutoff, expected_counts)
    if cutoff == EXPLICIT:
        assert expected == _oracle(registered_game.admin, None, FULL_COUNTS)
    card = _prepare(publication, cutoff)
    _approve_and_compare(publication, card, expected)
    assert len(registered_game.source_connections) == connection_count


def test_replacing_cutoff_invalidates_previous_approval(registered_game, publication):
    stale = _prepare(publication, BEFORE_NOV_9_RETURN)
    current = _prepare(publication, AT_NOV_9_RETURN)
    assert current.snapshot_id == stale.snapshot_id
    assert current.token != stale.token
    assert publication.publisher.create(stale.token, CONTEXT, Action.CREATE).status == Status.UNAPPROVED
    _assert_pending(publication)

    # Crossing 20:00 admits the second D7 player while November 3 D7 remains unobservable.
    expected = _oracle(registered_game.admin, AT_NOV_9_RETURN, FULL_COUNTS[:5])
    _approve_and_compare(publication, current, expected)


def test_invalid_cutoff_is_rejected_before_preview(publication):
    outcome = publication.publisher.prepare(CONTEXT, cutoff_override="2026-11-10T21:35:00")
    assert outcome.status == Status.INVALID
    publication.preview.assert_not_called()
    publication.read_payloads.assert_not_called()
    _assert_pending(publication)
