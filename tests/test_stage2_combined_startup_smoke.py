r"""Opt-in smoke of the pinned combined Gateway overlay with the #426 product.

Use an exact #426 checkout for the product imports and pass the local game
handoff SQL to the existing network-disabled PostgreSQL fixture:

    STAGE2_GATEWAY_OVERLAY_ROOT=/path/to/combined-release/runtime/repo \
    STAGE2_GAME_SOURCE_SQL=/path/to/game_source_tables-postgres.sql \
    PYTHONPATH=/path/to/53b61a7-checkout/src \
      python -m pytest -o pythonpath= -q tests/test_stage2_combined_startup_smoke.py

The Python environment needs the repo test dependencies, pyiceberg with its SQL
catalog dependencies, and slack-sdk with TableBlock support. The PostgreSQL
fixture uses the local Docker socket and a cached postgres:18.7 image.
"""

import asyncio
from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import sqlite3
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

OVERLAY_ROOT = os.environ.get("STAGE2_GATEWAY_OVERLAY_ROOT")
if not OVERLAY_ROOT:
    # Do not import historical runtime or optional adapters under ordinary collection.
    pytest.skip("set STAGE2_GATEWAY_OVERLAY_ROOT to opt in", allow_module_level=True)

import psycopg
from psycopg import sql

from nl_mart import stage2_service
from nl_mart.offline_adapter import RawResponse, ScriptedAdapter
from nl_mart.stage2_gold_store import create_stage2_gold_store
from test_stage2_demo_e2e import _gold_state
from test_stage2_game_source_e2e import EXPECTED_DAILY, _assert_purchase_first_load, _completed_daily
from test_stage2_game_source_e2e import game_source, registered_game  # noqa: F401 - shared fixtures
from test_stage2_gold_store import postgres  # noqa: F401 - shared fixture


COMMIT = "53b61a7c3ea7941188a48e3d3ee362ce2030d8cd"
SERVICE_SHA256 = "d62aceff9bb53e68f14d057bed75c88042d503384b9805ef2ee3bb920031b952"
OVERLAY_FILES = {
    "elp-standing-release/slack_publisher.py": (
        "slack_publisher", "9a9a7fcc6ec0a8a8849a763f434362935d08edf04f98e279fb799d85ca13a94c",
    ),
    "gateway/elp_stage2.py": (
        "gateway.elp_stage2", "8967e56e5c96859f2ee852df713b1473f4c90c9f0edf8ec42bcbd3112830c3a9",
    ),
}
EMPTY_GOLD = ((None, None), 0, 0)
THREAD = "1796688000.000001"
BOT_ID, BOT_USER = "B123", "U456"
CREATE, CANCEL, VIEW = "elp_stage2_create", "elp_stage2_cancel", "elp_stage2_view"
DESIGN = "Total paid_amount by purchase day from game_demo.purchases"
QUERY = "Show daily purchase revenue from 2026-11-01 through 2026-11-10"


def _posted_button_matches(body, action, action_id):
    """Test host callback for matching a button in the echoed Slack receipt."""
    blocks = [block for block in body["message"]["blocks"]
              if block.get("block_id") == action["block_id"] and block["type"] == "actions"]
    return len(blocks) == 1 and sum(
        button["type"] == "button" and button["action_id"] == action_id
        and button["value"] == action["value"] for button in blocks[0]["elements"]
    ) == 1


@pytest.fixture
def overlay_modules(tmp_path, monkeypatch):
    root = Path(OVERLAY_ROOT).resolve(strict=True)
    copied_repo = tmp_path / "runtime" / "repo"
    copies = {}
    for relative, (name, digest) in OVERLAY_FILES.items():
        external = root / relative
        assert external.resolve(strict=True) == external and external.is_file(), relative
        content = external.read_bytes()
        assert sha256(content).hexdigest() == digest, f"unexpected combined-release digest for {relative}"
        local = copied_repo / relative
        local.parent.mkdir(parents=True, exist_ok=True)
        local.write_bytes(content)
        copies[name] = local

    assert sha256(Path(stage2_service.__file__).read_bytes()).hexdigest() == SERVICE_SHA256, (
        f"import #426 product from {COMMIT} with PYTHONPATH and pytest -o pythonpath="
    )
    slack_sdk = pytest.importorskip("slack_sdk")
    monkeypatch.setattr(slack_sdk.WebClient, "api_call", Mock(side_effect=AssertionError("offline Slack only")))
    gateway = ModuleType("gateway")
    gateway.__path__ = [str(copied_repo / "gateway")]
    monkeypatch.setitem(sys.modules, "gateway", gateway)
    host = ModuleType("gateway.elp_multiplex")
    host._posted_button_matches = _posted_button_matches
    monkeypatch.setitem(sys.modules, host.__name__, host)

    modules = {}
    for name, path in copies.items():
        spec = spec_from_file_location(name, path)
        module = module_from_spec(spec)
        monkeypatch.setitem(sys.modules, name, module)
        spec.loader.exec_module(module)
        modules[name] = module

    route_module = modules["gateway.elp_stage2"]
    assert route_module.COMMIT == COMMIT
    assert route_module.OPERATION_LOCK == tmp_path / "stage2-operation.lock"
    route_module.OPERATION_LOCK.touch()
    return route_module, modules["slack_publisher"]


def _sealed_entry(path, data):
    path.write_bytes(data)
    path.chmod(0o600)
    return {"path": str(path), "sha256": sha256(data).hexdigest()}


class SlackDouble:
    def __init__(self, scope):
        self.scope = scope
        self.handlers = {}
        self.messages = []
        self.app = Mock(spec=["action"])
        self.app.action.side_effect = self._register
        self.client = Mock(spec=["chat_postMessage"])
        self.client.chat_postMessage.side_effect = self._post

    def _register(self, action_id):
        def register(handler):
            assert action_id not in self.handlers
            self.handlers[action_id] = handler
        return register

    def _post(self, *, channel, thread_ts, blocks, **kwargs):
        assert channel == self.scope.channel and thread_ts == THREAD
        message = {
            "ts": f"1796688001.{len(self.messages):06d}", "thread_ts": thread_ts,
            "bot_id": BOT_ID, "user": BOT_USER, "app_id": self.scope.app, "blocks": blocks,
        }
        self.messages.append(message)
        return {"ok": True, "channel": channel, "ts": message["ts"], "message": message}

    @property
    def text(self):
        return self.messages[-1]["blocks"][0]["text"]["text"]

    def click(self, action_id, message, *, user=None):
        block = message["blocks"][1]
        (button,) = [item for item in block["elements"] if item["action_id"] == action_id]
        action = {**button, "block_id": block["block_id"]}
        body = {
            "type": "block_actions", "api_app_id": self.scope.app, "team": {"id": self.scope.workspace},
            "user": {"id": user or self.scope.user}, "channel": {"id": self.scope.channel},
            "message": message, "actions": [action], "container": {
                "type": "message", "is_ephemeral": False, "channel_id": self.scope.channel,
                "message_ts": message["ts"], "thread_ts": message["thread_ts"],
            },
        }
        ack = AsyncMock()
        asyncio.run(self.handlers[action_id](ack, body, action))
        ack.assert_awaited_once_with()


@pytest.fixture
def smoke(overlay_modules, request, tmp_path, monkeypatch):
    if not os.environ.get("STAGE2_GAME_SOURCE_SQL"):
        pytest.fail("set STAGE2_GAME_SOURCE_SQL to the trusted game handoff SQL")
    jobs, demo, source_connections = request.getfixturevalue("registered_game")
    admin, params = request.getfixturevalue("game_source")
    gateway, publisher = overlay_modules
    scope = publisher.Scope("A123", "T123", "U123", "C456")
    slack = SlackDouble(scope)

    model = ScriptedAdapter([RawResponse(json.dumps(response)) for response in (
        {
            "route": "operator", "interpretation": DESIGN, "definitions": {},
            "marts": [{"name": demo.target.name, "op": "aggregate", "grains": ["day"],
                       "measures": ["sum_paid_amount"]}],
        },
        {"metric": demo.metric, "start": "2026-11-01", "end": "2026-11-10"},
    )])
    connect_roles = []

    def connect_gold(access):
        role = demo.gold_role(access)
        connect_roles.append(role)
        return psycopg.connect(**params, user=role)

    def open_gold(enrollment, *, target, metric_id):
        assert (enrollment, target, metric_id) == (demo.enrollment, demo.target, demo.metric)
        return create_stage2_gold_store(
            enrollment, target=target, metric_id=metric_id,
            connect_read=lambda: connect_gold("reader"),
            connect_write=lambda: connect_gold("writer"),
        )

    binding = ModuleType("_stage2_combined_smoke_bindings")
    binding.JOBS, binding.MODEL, binding.open_gold = jobs, model, Mock(side_effect=open_gold)
    monkeypatch.setitem(sys.modules, binding.__name__, binding)
    snapshot = tmp_path / "snapshot.py"
    registry = tmp_path / "registry.json"
    evidence, digest = jobs.read_first_load_receipt(demo.provenance)
    config = {
        "approved": True, "supersedes_revoked_phase2": True, "commit": COMMIT,
        "expires_at": (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(),
        "explorer_url": "https://explorer.fixture.invalid/",
        "source_id": evidence.provenance.source_id, "source_version": evidence.provenance.version,
        "object_id": evidence.provenance.object_id, "config_sha256": evidence.provenance.config_sha256,
        "job_id": evidence.result.directory.name, "silver_sha256": digest,
        "registry": _sealed_entry(registry, json.dumps({
            "app": scope.app, "workspace": scope.workspace,
            "channels": {scope.channel: {scope.user: "query_create"}},
        }).encode()),
        "snapshot": _sealed_entry(snapshot, f"from {binding.__name__} import JOBS, MODEL\n".encode()),
        "gold": _sealed_entry(tmp_path / "gold.py", f"from {binding.__name__} import open_gold\n".encode()),
    }
    authority = tmp_path / "authority.json"
    _sealed_entry(authority, json.dumps(config).encode())

    count = len(source_connections)
    assert _gold_state(admin, demo) == EMPTY_GOLD

    def build():
        return gateway.build(scope, str(authority))

    def attach(route):
        allowed = Mock(side_effect=lambda destination: destination == publisher.Destination(scope, THREAD))
        receiver = route.attach(slack.app, slack.client, allowed, BOT_ID, BOT_USER)
        assert set(slack.handlers) == {CREATE, CANCEL, VIEW}
        allowed.assert_not_called()
        return receiver

    def assert_unpublished():
        assert _gold_state(admin, demo) == EMPTY_GOLD
        binding.open_gold.assert_not_called()
        assert connect_roles == []

    yield SimpleNamespace(
        build=build, attach=attach, authority=authority, config=config, registry=registry,
        snapshot=snapshot, binding=binding, model=model, slack=slack, jobs=jobs, demo=demo,
        admin=admin, connect_roles=connect_roles, assert_unpublished=assert_unpublished,
    )
    assert len(source_connections) == count


def _create_card(receiver, slack):
    receiver.route_text(f"stage2 design {DESIGN}", THREAD)
    assert slack.text.startswith("examples\n")
    receiver.route_text('stage2 answer {"example_calculation":"confirm"}', THREAD)
    assert "purchased_at (Asia/Seoul) · SUM(paid_amount)" in slack.text
    assert "payment_status = COMPLETED" in slack.text
    assert slack.text.endswith("CANCELED, COMPLETED, REFUNDED")
    return slack.messages[-1]


def test_build_attach_and_approved_create_view(smoke, request):
    state, versions, daily = (
        sql.Identifier(smoke.demo.enrollment.gold_target, table)
        for table in ("stage2_state", "stage2_versions", "stage2_daily")
    )

    def reset_gold():
        with smoke.admin.transaction():
            smoke.admin.execute(sql.SQL(
                "UPDATE {} SET committed_version = NULL, registered_version = NULL"
            ).format(state))
            smoke.admin.execute(sql.SQL("DELETE FROM {}").format(daily))
            smoke.admin.execute(sql.SQL("DELETE FROM {}").format(versions))

    request.addfinalizer(reset_gold)
    route = smoke.build()
    assert route.current()
    smoke.assert_unpublished()
    receiver = smoke.attach(route)
    smoke.assert_unpublished()
    smoke.slack.client.chat_postMessage.assert_not_called()
    assert not smoke.model.requests
    assert smoke.admin.execute(
        "SELECT nspowner::regrole::text FROM pg_namespace WHERE nspname = %s",
        (smoke.demo.enrollment.gold_target,),
    ).fetchone() == ("stage2_provisioner",)

    card = _create_card(receiver, smoke.slack)
    smoke.slack.click(CREATE, card, user="U999")
    assert smoke.slack.messages[-1] is card
    smoke.assert_unpublished()
    smoke.slack.click(CREATE, card)
    assert smoke.slack.text == "published"
    expected = _completed_daily(smoke.admin)
    assert expected == EXPECTED_DAILY
    assert _gold_state(smoke.admin, smoke.demo) == ((1, 1), 1, len(expected))
    assert smoke.admin.execute(sql.SQL("SELECT day, total FROM {} ORDER BY day").format(daily)).fetchall() == expected

    receiver.route_text(f"stage2 query {QUERY}", THREAD)
    view_card = smoke.slack.messages[-1]
    assert smoke.slack.text == "dm_daily_payment.total\n2026-11-01 ~ 2026-11-10 (Asia/Seoul)"
    smoke.slack.click(VIEW, view_card)
    heading, *lines = smoke.slack.text.splitlines()
    assert heading == "날짜 (Asia/Seoul)  |  결제 합계"
    rows = [(day, Decimal(total)) for day, total in (line.split("  |  ") for line in lines)]
    assert rows == [(day.isoformat(), total) for day, total in expected]
    assert sum(total for _, total in rows) == 47300
    assert set(smoke.connect_roles) == {smoke.demo.gold_role("reader"), smoke.demo.gold_role("writer")}
    assert [json.loads(call.prompt)["request"] for call in smoke.model.requests] == [DESIGN, QUERY]


@pytest.mark.parametrize("fault, error, message", [
    ("missing-authority", FileNotFoundError, None),
    ("expired-authority", ValueError, "activation authority rejected"),
    ("changed-binding", ValueError, "binding digest mismatch"),
    ("missing-model", KeyError, "MODEL"),
])
def test_build_refuses_invalid_authority(smoke, fault, error, message):
    if fault == "missing-authority":
        smoke.authority.unlink()
    elif fault == "expired-authority":
        smoke.config["expires_at"] = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
    elif fault == "changed-binding":
        smoke.registry.write_bytes(smoke.registry.read_bytes() + b"\n")
    elif fault == "missing-model":
        smoke.config["snapshot"] = _sealed_entry(
            smoke.snapshot, f"from {smoke.binding.__name__} import JOBS\n".encode(),
        )
    if fault in {"expired-authority", "missing-model"}:
        _sealed_entry(smoke.authority, json.dumps(smoke.config).encode())

    with pytest.raises(error, match=message):
        smoke.build()
    smoke.assert_unpublished()
    smoke.slack.app.action.assert_not_called()
    smoke.slack.client.chat_postMessage.assert_not_called()
    assert not smoke.model.requests


def test_changed_binding_revokes_attached_route(smoke):
    route = smoke.build()
    receiver = smoke.attach(route)
    card = _create_card(receiver, smoke.slack)
    registry = smoke.registry.read_bytes()
    smoke.registry.write_bytes(registry + b"\n")
    smoke.slack.click(CREATE, card)
    assert not route.current()
    smoke.registry.write_bytes(registry)
    assert not route.current()
    assert smoke.slack.messages[-1] is card
    smoke.assert_unpublished()


def test_changed_registered_receipt_blocks_pending_create_and_rebuild(smoke):
    receiver = smoke.attach(smoke.build())
    card = _create_card(receiver, smoke.slack)
    provenance = smoke.demo.provenance
    changed = sha256(b"changed local receipt").hexdigest()
    update_receipt = """
        UPDATE source_first_load_receipts SET silver_sha256 = ?
        WHERE source_id = ? AND version = ? AND object_id = ?
    """
    with closing(sqlite3.connect(smoke.jobs.store.database_path)) as database:
        with database:
            assert database.execute(update_receipt, (
                changed, provenance.source_id, provenance.version, provenance.object_id,
            )).rowcount == 1
        try:
            assert smoke.jobs.read_first_load_receipt(provenance)[1] == changed
            smoke.slack.click(CREATE, card)
            assert smoke.slack.text == "content_changed"
            with pytest.raises(ValueError, match="first_load"):
                smoke.build()
            smoke.assert_unpublished()
        finally:
            with database:
                database.execute(update_receipt, (
                    smoke.config["silver_sha256"], provenance.source_id, provenance.version, provenance.object_id,
                ))


def test_build_refuses_changed_silver_bytes(smoke):
    silver = _assert_purchase_first_load(smoke.jobs, smoke.demo).silver_database
    original = silver.read_bytes()
    try:
        silver.write_bytes(original + b"changed local silver")
        with pytest.raises(ValueError, match="silver_sha256_mismatch"):
            smoke.build()
        smoke.assert_unpublished()
        smoke.slack.client.chat_postMessage.assert_not_called()
    finally:
        silver.write_bytes(original)


def test_gold_write_failure_is_reported_without_publication(smoke):
    receiver = smoke.attach(smoke.build())
    card = _create_card(receiver, smoke.slack)
    smoke.assert_unpublished()
    daily = sql.Identifier(smoke.demo.enrollment.gold_target, "stage2_daily")
    writer = sql.Identifier(smoke.demo.gold_role("writer"))
    smoke.admin.execute(sql.SQL("REVOKE INSERT ON {} FROM {}").format(daily, writer))
    try:
        smoke.slack.click(CREATE, card)
        assert smoke.slack.text == "failed"
        assert smoke.connect_roles == [smoke.demo.gold_role("writer")]
        assert _gold_state(smoke.admin, smoke.demo) == EMPTY_GOLD
    finally:
        smoke.admin.execute(sql.SQL("GRANT INSERT ON {} TO {}").format(daily, writer))
