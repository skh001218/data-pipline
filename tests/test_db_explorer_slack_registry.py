import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from threading import Barrier
from unittest.mock import Mock

import pytest

from db_explorer.slack_registry import SlackDirectoryUser, SlackRegistry, SlackRegistryError, USAGE_RESULTS
from nl_mart.slack_user_gate import (
    CurrentPermission, Denial, DenialReason, Permission, RequestKind, SlackRequest, SlackUserGate,
)


WORKSPACE = "T0123456789"
OTHER_WORKSPACE = "T9876543210"
USER = "U0123456789"
OTHER_USER = "W0123456789"
CHANNEL = "C0123456789"
ALICE = "alice@example.test"
BOB = "bob@example.test"
MEMBER = SlackDirectoryUser(USER, WORKSPACE, "Example Member", is_bot=False, deleted=False)


@pytest.fixture
def registry(tmp_path):
    members = {USER: MEMBER, OTHER_USER: replace(MEMBER, slack_user_id=OTHER_USER)}
    directory = Mock(side_effect=members.get)
    path = tmp_path / "registry.sqlite"
    clock = Mock(return_value=1_800_000_000)
    store = SlackRegistry(path, workspace_id=WORKSPACE, directory=directory, clock=clock)
    return store, path, directory, members, clock


@pytest.mark.parametrize("bad_id", ["", "U", "U01", "u0123456789", "A0123456789", "U１２", "U0-1", "<@U01>",
                                    " U01", "U01\n", "U" + "0" * 64, None])
def test_user_id_is_exact_and_invalid_input_never_reaches_directory(registry, bad_id):
    store, _, directory, _, _ = registry
    with pytest.raises(SlackRegistryError, match="^invalid_user_id$"):
        store.register_user(ALICE, bad_id, "query")
    directory.assert_not_called()
    assert store.list_users() == store.list_changes() == []


@pytest.mark.parametrize(("fields", "error"), [
    ({"is_bot": True}, "ineligible_user"), ({"deleted": True}, "ineligible_user"),
    ({"is_app_user": True}, "ineligible_user"), ({"is_stranger": True}, "ineligible_user"),
    ({"is_bot": None}, "ineligible_user"), ({"display_name": " "}, "ineligible_user"),
    ({"workspace_id": OTHER_WORKSPACE}, "user_not_found"), ({"slack_user_id": OTHER_USER}, "user_not_found"),
])
def test_lookup_and_save_require_same_workspace_active_human(registry, fields, error):
    store, _, directory, members, _ = registry
    assert store.lookup_user(USER) == {"user_id": USER, "display_name": "Example Member"}
    members[USER] = replace(MEMBER, **fields)
    with pytest.raises(SlackRegistryError, match=f"^{error}$"):
        store.register_user(ALICE, USER, "query")
    assert [call.args for call in directory.call_args_list] == [(USER,), (USER,)]
    assert store.list_users() == store.list_changes() == []


def test_missing_system_and_unavailable_directory_entries(registry):
    store, _, directory, _, _ = registry
    with pytest.raises(SlackRegistryError, match="^user_not_found$"):
        store.lookup_user("U0000000000")
    directory.reset_mock()
    with pytest.raises(SlackRegistryError, match="^ineligible_user$"):
        store.lookup_user("USLACKBOT")
    directory.assert_not_called()

    directory.side_effect = OSError("private provider response")
    with pytest.raises(SlackRegistryError, match="^directory_unavailable$") as exc:
        store.register_user(ALICE, USER, "query")
    assert exc.value.__suppress_context__
    assert store.list_users() == store.list_changes() == []


def test_shared_lifecycle_and_actor_attribution(registry):
    store, path, directory, _, clock = registry
    second = SlackRegistry(path, workspace_id=WORKSPACE, directory=directory, clock=clock)
    assert store.register_user(ALICE, USER, "query")
    assert not second.register_user(BOB, USER, "query_create")
    assert second.list_users() == [{
        "user_id": USER, "display_name": "Example Member", "permission": "query", "status": "active",
        "registered_at": clock.return_value, "registered_by": ALICE, "changed_by": ALICE, "last_used_at": None,
    }]
    assert second.change_user(BOB, USER, "change", permission="query_create")
    assert not second.change_user(BOB, USER, "change", permission="query_create")
    assert store.change_user(ALICE, USER, "suspend")
    assert not store.change_user(ALICE, USER, "suspend")
    assert second.list_users()[0]["status"] == "suspended"
    assert second.change_user(BOB, USER, "resume")
    assert store.list_users()[0]["changed_by"] == BOB
    assert store.list_users()[0]["registered_by"] == ALICE
    assert second.change_user(BOB, USER, "delete")
    assert not second.change_user(BOB, USER, "delete")
    assert store.list_users() == []
    assert [(row["action"], row["actor"], row["previous_permission"], row["permission"])
            for row in store.list_changes()] == [
        ("delete", BOB, "query_create", None),
        ("resume", BOB, "query_create", "query_create"),
        ("suspend", ALICE, "query_create", "query_create"),
        ("change", BOB, "query", "query_create"),
        ("register", ALICE, None, "query"),
    ]
    assert second.list_changes() == store.list_changes()
    with pytest.raises(SlackRegistryError, match="^workspace_mismatch$"):
        SlackRegistry(path, workspace_id=OTHER_WORKSPACE)
    assert store.register_user(ALICE, OTHER_USER, "query")


def test_invalid_mutations_do_not_change_users_or_audit(registry):
    store, _, directory, _, _ = registry
    with pytest.raises(SlackRegistryError, match="^invalid_permission$"):
        store.register_user(ALICE, USER, "create")
    directory.assert_not_called()
    assert store.register_user(ALICE, USER, "query")
    before = store.list_users(), store.list_changes()
    for action, permission, error in [
        ("change", None, "invalid_permission"), ("change", "admin", "invalid_permission"),
        ("suspend", "query", "invalid_permission"), ("replace", None, "invalid_action"),
    ]:
        with pytest.raises(SlackRegistryError, match=f"^{error}$"):
            store.change_user(BOB, USER, action, permission=permission)
    assert (store.list_users(), store.list_changes()) == before


def test_duplicate_concurrent_registration_has_one_winner_and_one_audit(registry):
    store, path, _, _, clock = registry
    barrier = Barrier(2, timeout=5)

    def lookup(user_id):
        assert user_id == USER
        barrier.wait()
        return MEMBER

    first = SlackRegistry(path, workspace_id=WORKSPACE, directory=lookup, clock=clock)
    second = SlackRegistry(path, workspace_id=WORKSPACE, directory=lookup, clock=clock)
    with ThreadPoolExecutor(max_workers=2) as pool:
        one = pool.submit(first.register_user, ALICE, USER, "query")
        two = pool.submit(second.register_user, BOB, USER, "query_create")
        assert sorted((one.result(), two.result())) == [False, True]
    user, = store.list_users()
    audit, = store.list_changes()
    assert audit["actor"] == user["registered_by"]
    assert audit["permission"] == user["permission"]


def test_audit_insert_failure_rolls_back_registration_updates_and_delete(registry):
    store, path, _, _, _ = registry
    assert store.register_user(ALICE, USER, "query")
    before = store.list_users(), store.list_changes()
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("""
            CREATE TRIGGER reject_audit BEFORE INSERT ON slack_user_changes
            BEGIN SELECT RAISE(ABORT, 'test audit failure'); END
        """)
    operations = [
        lambda: store.register_user(BOB, OTHER_USER, "query_create"),
        lambda: store.change_user(BOB, USER, "change", permission="query_create"),
        lambda: store.change_user(BOB, USER, "suspend"),
        lambda: store.change_user(BOB, USER, "delete"),
    ]
    for operation in operations:
        with pytest.raises(sqlite3.IntegrityError, match="test audit failure"):
            operation()
        assert (store.list_users(), store.list_changes()) == before


def test_worker_gate_reads_live_sqlite_and_records_final_outcome(registry):
    store, path, directory, _, clock = registry
    worker = SlackRegistry(path, workspace_id=WORKSPACE, clock=clock)
    query, plan, execute, publish = Mock(), Mock(), Mock(), Mock()

    def read_permission(user_id):
        row = worker.read_permission(user_id, workspace_id=WORKSPACE)
        if row is not None:
            return CurrentPermission(Permission(row["permission"]), row["active"])
        return None

    def write_usage(record):
        code = record.reason or record.result
        if code in (DenialReason.NOT_REQUESTER, DenialReason.PERMISSION_UNAVAILABLE):
            code = "permission_denied"
        worker.record_usage(record.user_id, record.channel_id, record.kind, code)

    gate = SlackUserGate(allowed_channels=[CHANNEL], read_permission=read_permission, write_usage=write_usage)
    query_request = SlackRequest(USER, CHANNEL, RequestKind.QUERY)
    create_request = replace(query_request, kind=RequestKind.CREATE)
    approval = replace(query_request, kind=RequestKind.APPROVAL, requester_user_id=USER)

    assert gate.run(query_request, execute=query) == Denial(DenialReason.UNREGISTERED)
    query.assert_not_called()
    assert store.register_user(ALICE, USER, "query")
    directory.reset_mock()
    assert gate.run(replace(query_request, channel_id="C123"), execute=query) == Denial(DenialReason.OUTSIDE_CHANNEL)
    assert worker.read_permission(USER, workspace_id=OTHER_WORKSPACE) is None
    assert gate.run(create_request, execute=plan) == Denial(DenialReason.NO_PERMISSION)
    assert gate.run(approval, execute=execute) == Denial(DenialReason.NO_PERMISSION)
    assert store.change_user(BOB, USER, "suspend")
    assert gate.run(query_request, execute=query) == Denial(DenialReason.SUSPENDED)
    query.assert_not_called()
    plan.assert_not_called()
    execute.assert_not_called()
    publish.assert_not_called()

    assert store.change_user(BOB, USER, "resume")
    assert gate.run(query_request, execute=query) is query.return_value
    query.assert_called_once_with()
    assert store.change_user(BOB, USER, "change", permission="query_create")
    assert gate.run(replace(approval, requester_user_id=OTHER_USER), execute=execute) == Denial(DenialReason.NOT_REQUESTER)
    assert gate.run(replace(approval, requester_user_id=None), execute=execute) == Denial(DenialReason.NOT_REQUESTER)
    execute.assert_not_called()

    def suspend_during_preparation():
        assert store.change_user(BOB, USER, "suspend")

    assert gate.run(create_request, prepare=suspend_during_preparation, execute=plan) == Denial(DenialReason.SUSPENDED)
    plan.assert_not_called()
    assert store.change_user(BOB, USER, "resume")
    assert gate.run(create_request, execute=plan) is plan.return_value
    plan.assert_called_once_with()

    def downgrade_during_execution():
        assert store.change_user(BOB, USER, "change", permission="query")

    execute.side_effect = downgrade_during_execution
    assert gate.run(approval, execute=execute, publish=publish) == Denial(DenialReason.NO_PERMISSION)
    execute.assert_called_once_with()
    publish.assert_not_called()
    assert store.change_user(BOB, USER, "change", permission="query_create")
    execute.side_effect = None
    assert gate.run(approval, execute=execute, publish=publish) is execute.return_value
    publish.assert_called_once_with(execute.return_value)
    assert store.change_user(BOB, USER, "delete")
    assert gate.run(query_request, execute=query) == Denial(DenialReason.UNREGISTERED)
    assert len(store.list_usage()) == 13
    assert len(store.list_usage(result="permission_denied")) == 5
    assert len(store.list_usage(result="processed")) == 3
    directory.assert_not_called()


def test_usage_filters_and_privacy_survive_user_deletion(registry):
    store, path, _, _, clock = registry
    assert store.register_user(ALICE, USER, "query")
    assert store.list_users()[0]["last_used_at"] is None
    for code in USAGE_RESULTS:
        store.record_usage(USER, CHANNEL, "query", code)
        row, = store.list_usage(result=code)
        assert row == {
            "time": clock.return_value, "user_id": USER, "channel_id": CHANNEL, "kind": "query",
            "result": "processed" if code == "processed" else "denied",
            "reason": None if code == "processed" else code,
        }
        clock.return_value += 1
    assert store.list_users()[0]["last_used_at"] == 1_800_000_000
    assert store.change_user(BOB, USER, "delete")
    assert [row["reason"] or row["result"] for row in store.list_usage()] == list(reversed(USAGE_RESULTS))
    with pytest.raises(SlackRegistryError, match="^invalid_usage_result$"):
        store.list_usage(result="processed' OR 1=1 --")
    with pytest.raises(SlackRegistryError, match="^invalid_usage_result$"):
        store.record_usage(USER, CHANNEL, "query", "freeform text")
    with pytest.raises(SlackRegistryError, match="^invalid_channel_id$"):
        store.record_usage(USER, "private request", "query", "unregistered")
    with pytest.raises(SlackRegistryError, match="^invalid_request_kind$"):
        store.record_usage(USER, CHANNEL, "SELECT sensitive", "processed")
    with pytest.raises(TypeError):
        store.record_usage(USER, CHANNEL, "query", "processed", request_text="private", result_rows=["private"])
    with closing(sqlite3.connect(path)) as db:
        columns = {row[1] for row in db.execute("PRAGMA table_info(slack_usage)")}
    assert columns == {"id", "time", "slack_user_id", "channel_id", "request_kind", "result"}
    assert b"private request" not in path.read_bytes()
