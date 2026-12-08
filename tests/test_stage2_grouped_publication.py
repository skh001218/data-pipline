import json
from contextlib import closing
from dataclasses import asdict, replace
from hashlib import sha256
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from _locks import HeldLock
from db_explorer import stage2_silver
from db_explorer.source_config import compile_source_config
from db_explorer.source_first_load import CollectionMode, FirstLoadResult, RelationLoad, _write_silver
from db_explorer.source_jobs import SourceJobs
from db_explorer.source_store import SourceStore
from generalization.source_v2.stage2_grouped_ratio import GroupedDailyPlan, GroupedRatio
from lake_io.local import LocalBackend
from lake_io.policy import DatasetPolicy, fault_dataset
from nl_mart import stage2_grouped_publication
from nl_mart.approval import Action, Actor, Outcome, Status
from nl_mart.local_publication import LocalMartStore, MartTarget
from nl_mart.slack_user_gate import CurrentPermission, Permission, SlackUserGate
from nl_mart.stage2_grouped_publication import Stage2GroupedCard, Stage2GroupedPublication
from nl_mart.stage2_publication_binding import PublicationContext


CONTEXT = PublicationContext(Actor("channel", "owner"), "thread")
TARGET = MartTarget("survey", "daily_responses")
RELATION = "public.responses"
PLAN = GroupedDailyPlan("opened_at", "Asia/Seoul", ("region", "score"), "respondent", "closed_at", (
    GroupedRatio("positive_rate", "verdict", "positive"),
    GroupedRatio("negative_rate", "verdict", "negative"),
))


@pytest.fixture
def harness(tmp_path):
    fields = {
        "id": "bigint",
        "opened_at": "timestamp with time zone",
        "closed_at": "timestamp with time zone",
        "region": "text",
        "score": "numeric",
        "respondent": "bigint",
        "verdict": "text",
        "private_note": "text",
    }
    table = {
        "id": "pg:public:responses", "schema": "public", "name": "responses", "primaryKey": ["id"],
        "columns": [{"name": name, "type": kind, "nullable": name != "id"} for name, kind in fields.items()],
    }
    config = compile_source_config(
        source_id=TARGET.source_id, verified_inspect={"objects": [table]},
        tables=[{"objectId": table["id"], "mode": "snapshot", "keyColumn": "id", "timeColumn": None}],
    )
    config.update(action="connect", status="connecting", name="Survey", username="reader", target_id="fixture")
    registry = SourceStore(tmp_path / "registry.sqlite", tmp_path / "credential.key")
    version = registry.save(TARGET.source_id, config, actor="admin", expected_version=0)
    directory = tmp_path / "loads" / ("a" * 32)
    (directory / "warehouse").mkdir(parents=True)
    (directory / "catalog.sqlite").touch()

    def payload(row_id, region, closed, verdict):
        row = dict(id=row_id, opened_at="2026-12-07T16:00:00+00:00", closed_at=closed,
                   region=region, score="exact-score", respondent=12, verdict=verdict,
                   private_note={"unprojected": "private-row-content"})
        return json.dumps(row).replace('"exact-score"', '1.25')

    close_time = "2026-12-07T16:30:00+00:00"
    _write_silver(directory, [[
        (1, "[1]", payload(1, "east", close_time, "positive")),
        (2, "[2]", payload(2, "east", close_time, "negative")),
        (3, "[3]", payload(3, None, None, None)),
    ]], lambda *_: None)
    silver = directory / "silver.sqlite"
    load = FirstLoadResult(directory, (
        RelationLoad("public", "responses", ("id",), CollectionMode.SNAPSHOT, "relation_1", 3, 3, 3),
    ))

    batch = "e" * 64
    dataset = fault_dataset(batch, "eval")
    backend = LocalBackend(tmp_path / "lake", policy=DatasetPolicy("fault_test", batch))
    state = SimpleNamespace(
        permissions={CONTEXT.actor.user_id: CurrentPermission(Permission.QUERY_CREATE, True)},
        writer_enter=lambda: None,
    )

    class WriterLock(HeldLock):
        def __enter__(self):
            state.writer_enter()
            return super().__enter__()

    store = LocalMartStore(backend, dataset, WriterLock)
    gate = SlackUserGate(allowed_channels=[CONTEXT.actor.channel_id],
                         read_permission=state.permissions.get, write_usage=lambda _: None)
    with closing(SourceJobs(None, registry, directory.parent)) as jobs:
        receipt = jobs._first_load_receipt(version, directory.name, config["tables"], load)
        jobs._record_collection(version, receipt=receipt)

        def make_publisher(**changes):
            params = dict(jobs=jobs, gate=gate, target=TARGET, relation=RELATION,
                          gold_schema="gold_survey", plan=PLAN, store=store)
            return Stage2GroupedPublication(**(params | changes))

        yield SimpleNamespace(publisher=make_publisher(), make_publisher=make_publisher, registry=registry,
                              version=version, silver=silver, store=store, backend=backend,
                              dataset=dataset, state=state)


def _card(harness):
    card = harness.publisher.prepare(CONTEXT)
    assert isinstance(card, Stage2GroupedCard), card
    return card


def test_prepare_only_reads_metadata_and_publish_writes_verified_json(harness, monkeypatch):
    read = Mock(wraps=stage2_silver.read_stage2_silver_grouped)
    read_bytes = Mock(wraps=stage2_silver._read_bytes)
    aggregate = Mock(wraps=stage2_grouped_publication.prepare_stage2_grouped_ratio)
    monkeypatch.setattr(stage2_silver, "read_stage2_silver_grouped", read)
    monkeypatch.setattr(stage2_silver, "_read_bytes", read_bytes)
    monkeypatch.setattr(stage2_grouped_publication, "prepare_stage2_grouped_ratio", aggregate)

    card = _card(harness)
    assert card.target == TARGET
    assert card.provenance.config_sha256 == harness.version.config_sha256
    assert card.silver_sha256 == sha256(harness.silver.read_bytes()).hexdigest()
    assert card.plan == PLAN
    for wrong_context in (
        replace(CONTEXT, thread_id="other"),
        replace(CONTEXT, actor=replace(CONTEXT.actor, user_id="other")),
        replace(CONTEXT, actor=replace(CONTEXT.actor, channel_id="other")),
    ):
        assert harness.publisher.create(card.token, wrong_context, Action.CREATE) == Outcome(Status.UNAPPROVED)
    assert harness.publisher.create("unknown", CONTEXT, Action.CREATE) == Outcome(Status.UNAPPROVED)
    read.assert_not_called()
    read_bytes.assert_not_called()
    aggregate.assert_not_called()
    assert harness.store.manifest(TARGET) is None

    assert harness.publisher.create(card.token, CONTEXT, Action.CREATE) == Outcome(Status.PUBLISHED)
    read.assert_called_once()
    assert read.call_args.kwargs == {
        "columns": ("opened_at", "region", "score", "respondent", "closed_at", "verdict"),
        "expected_sha256": card.silver_sha256,
        "expected_source_count": 3,
        "expected_bronze_count": 3,
        "expected_silver_count": 3,
    }
    aggregate.assert_called_once()
    assert read_bytes.call_count == 2
    assert harness.publisher.create(card.token, CONTEXT, Action.CREATE) == Outcome(Status.UNAPPROVED)
    with harness.backend.reading("test", harness.dataset, TARGET.partition, verify=True) as (_, files):
        persisted = {file.name: json.loads(file.read_bytes()) for file in files}
    settings = persisted["settings.json"]
    assert settings["source"] == asdict(card.provenance)
    assert card.receipt_digest == sha256(
        json.dumps(settings["receipt"], sort_keys=True, separators=(",", ":")).encode(),
    ).hexdigest()
    assert settings["plan_digest"] == card.plan_digest
    assert settings["plan"] == json.loads(json.dumps(asdict(PLAN)))
    assert persisted["result.bin"] == [
        dict(day="2026-12-08", region="east", score="1.25", unique_users=1, ended_count=2,
             positive_rate="0.500000", positive_rate_numerator=1, negative_rate="0.500000",
             negative_rate_numerator=1),
        dict(day="2026-12-08", region=None, score="1.25", unique_users=1, ended_count=0,
             positive_rate=None, positive_rate_numerator=0, negative_rate=None, negative_rate_numerator=0),
    ]


@pytest.mark.parametrize(("action", "status"), [(Action.REVISE, Status.REVISE), (Action.CANCEL, Status.CANCELLED)])
def test_other_actions_consume_card_without_publication(harness, monkeypatch, action, status):
    read = Mock()
    monkeypatch.setattr(stage2_silver, "read_stage2_silver_grouped", read)
    card = _card(harness)
    assert harness.publisher.create(card.token, CONTEXT, action) == Outcome(status)
    assert harness.publisher.create(card.token, CONTEXT, Action.CREATE) == Outcome(Status.UNAPPROVED)
    assert harness.store.manifest(TARGET) is None
    read.assert_not_called()


@pytest.mark.parametrize(("change", "status"), [
    ("acl", Status.DENIED), ("revision", Status.CHANGED), ("plan", Status.CHANGED), ("receipt", Status.CHANGED),
])
def test_stale_approval_cannot_read_rows(harness, monkeypatch, change, status):
    card = _card(harness)
    read = Mock()
    monkeypatch.setattr(stage2_silver, "read_stage2_silver_grouped", read)
    if change == "acl":
        harness.state.permissions.clear()
    elif change == "revision":
        version = harness.version
        harness.registry.save(TARGET.source_id, {**version.config, "name": "Revised"}, actor="admin",
                              expected_version=version.version, load_status="active")
    elif change == "plan":
        monkeypatch.setattr(harness.publisher, "_plan", replace(PLAN, ratios=(
            PLAN.ratios[0], replace(PLAN.ratios[1], value="neutral"),
        )))
    else:
        with closing(harness.registry._connect()) as connection, connection:
            connection.execute("UPDATE source_first_load_receipts SET silver_sha256 = ?", ("b" * 64,))
    assert harness.publisher.create(card.token, CONTEXT, Action.CREATE) == Outcome(status)
    assert harness.publisher.create(card.token, CONTEXT, Action.CREATE) == Outcome(Status.UNAPPROVED)
    assert harness.store.manifest(TARGET) is None
    read.assert_not_called()


@pytest.mark.parametrize(("change", "status"), [
    ("acl", Status.DENIED), ("receipt", Status.CHANGED), ("bytes", Status.CHANGED),
])
def test_writer_recheck_preserves_the_active_release(harness, change, status):
    card = _card(harness)
    assert harness.publisher.create(card.token, CONTEXT, Action.CREATE) == Outcome(Status.PUBLISHED)
    previous = harness.store.manifest(TARGET)
    card = _card(harness)

    def change_at_writer_entry():
        if change == "acl":
            harness.state.permissions.clear()
        elif change == "receipt":
            # Keep all receipt counts valid and the Silver digest unchanged.
            with closing(harness.registry._connect()) as connection, connection:
                connection.execute(
                    "UPDATE source_first_load_receipts SET source_count = 4, bronze_count = 4, silver_count = 4",
                )
        else:
            harness.silver.write_bytes(harness.silver.read_bytes() + b"replacement")

    harness.state.writer_enter = change_at_writer_entry
    assert harness.publisher.create(card.token, CONTEXT, Action.CREATE) == Outcome(status)
    assert harness.store.manifest(TARGET) == previous
    assert harness.publisher.create(card.token, CONTEXT, Action.CREATE) == Outcome(Status.UNAPPROVED)


def test_prepare_requires_enrollment_valid_plan_and_create_permission(harness, monkeypatch):
    read = Mock()
    monkeypatch.setattr(stage2_silver, "read_stage2_silver_grouped", read)
    invalid_plan = replace(PLAN, group_columns=("region", "missing"))
    assert harness.make_publisher(plan=invalid_plan).prepare(CONTEXT) == Outcome(Status.INVALID)
    assert harness.make_publisher(gold_schema="gold_other").prepare(CONTEXT) == Outcome(Status.INVALID)
    harness.state.permissions[CONTEXT.actor.user_id] = CurrentPermission(Permission.QUERY, True)
    assert harness.publisher.prepare(CONTEXT) == Outcome(Status.DENIED)
    assert harness.store.manifest(TARGET) is None
    read.assert_not_called()
