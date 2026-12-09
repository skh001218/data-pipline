import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier
from unittest.mock import Mock

import pytest

from db_explorer.slack_registry import SlackDirectoryUser, SlackRegistry, SlackRegistryError


WORKSPACE = "T0123456789"
OTHER_WORKSPACE = "T9876543210"
OWNER = "Subject-A"
OTHER_OWNER = "subject-a"
EMAIL = "member+team@example.test"


@pytest.fixture
def clients(tmp_path):
    path = tmp_path / "registry.sqlite"
    clock = Mock(return_value=10.0)
    first = SlackRegistry(path, workspace_id=WORKSPACE, clock=clock)
    second = SlackRegistry(path, workspace_id=WORKSPACE, clock=clock)
    return first, second, path, clock


def test_shared_owner_scoped_email_lifecycle(clients):
    first, second, _, clock = clients
    assert first.register_email(OWNER, " \tMember+Team@Example.Test ")
    assert second.register_email(OWNER, "other@example.test")
    assert second.list_emails(OTHER_OWNER) == []
    assert not second.revoke_email(OTHER_OWNER, EMAIL)
    clock.return_value = 15.0
    assert not second.register_email(OWNER, EMAIL)
    active, other = second.list_emails(OWNER)
    assert active == {
        "workspace_id": WORKSPACE,
        "owner_subject": OWNER,
        "email": EMAIL,
        "status": "active",
        "registered_at": 10.0,
        "revoked_at": None,
    }
    assert other["email"] == "other@example.test"
    assert second.email_owners(EMAIL.upper(), workspace_id=WORKSPACE) == (OWNER,)

    assert second.register_email(OTHER_OWNER, EMAIL)
    assert first.email_owners(EMAIL, workspace_id=WORKSPACE) == (OWNER, OTHER_OWNER)
    assert first.email_owners(EMAIL, workspace_id=OTHER_WORKSPACE) == ()
    assert first.email_owners(EMAIL, workspace_id=WORKSPACE.lower()) == ()

    clock.return_value = 20.0
    assert first.revoke_email(OWNER, EMAIL.upper())
    clock.return_value = 25.0
    assert not second.revoke_email(OWNER, EMAIL)
    assert second.list_emails(OWNER) == [dict(active, status="revoked", revoked_at=20.0), other]
    assert second.email_owners(EMAIL, workspace_id=WORKSPACE) == (OTHER_OWNER,)
    assert second.revoke_email(OTHER_OWNER, EMAIL)
    assert first.email_owners(EMAIL, workspace_id=WORKSPACE) == ()

    clock.return_value = 30.0
    assert second.register_email(OWNER, EMAIL)
    assert first.list_emails(OWNER) == [dict(active, registered_at=30.0), other]
    assert first.email_owners(EMAIL, workspace_id=WORKSPACE) == (OWNER,)
    assert first.list_users() == first.list_changes() == first.list_usage() == []


def test_allowlist_schema_and_database_workspace_binding(clients):
    first, second, path, _ = clients
    with pytest.raises(SlackRegistryError, match="^workspace_mismatch$"):
        SlackRegistry(path, workspace_id=OTHER_WORKSPACE)
    assert first.register_email(OWNER, EMAIL)
    assert second.email_owners(EMAIL, workspace_id=WORKSPACE) == (OWNER,)

    with closing(sqlite3.connect(path)) as db:
        assert [(row[1], row[2], row[3], row[5]) for row in db.execute("PRAGMA table_info(slack_email_allowlist)")] == [
            ("workspace_id", "TEXT", 1, 1),
            ("owner_subject", "TEXT", 1, 2),
            ("email", "TEXT", 1, 3),
            ("status", "TEXT", 1, 0),
            ("registered_at", "REAL", 1, 0),
            ("revoked_at", "REAL", 0, 0),
        ]
        assert [row[2] for row in db.execute("PRAGMA index_info(slack_email_active_lookup)")] == [
            "workspace_id", "email", "owner_subject",
        ]


def test_opening_a_legacy_database_preserves_slack_id_membership(tmp_path):
    path = tmp_path / "legacy.sqlite"
    member = SlackDirectoryUser("U0123456789", WORKSPACE, "Member", is_bot=False, deleted=False)
    legacy = SlackRegistry(path, workspace_id=WORKSPACE, directory=lambda _: member)
    assert legacy.register_user("admin@example.test", member.slack_user_id, "query")
    before = legacy.list_users(), legacy.list_changes()
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("DROP TABLE slack_email_allowlist")

    upgraded = SlackRegistry(path, workspace_id=WORKSPACE)
    assert upgraded.register_email(OWNER, EMAIL)
    assert upgraded.email_owners(EMAIL, workspace_id=WORKSPACE) == (OWNER,)
    assert (upgraded.list_users(), upgraded.list_changes()) == before


def test_concurrent_registration_and_revocation_each_change_one_row(clients):
    first, second, _, _ = clients
    with ThreadPoolExecutor(max_workers=2) as pool:
        for operations, status in [
            ((first.register_email, second.register_email), "active"),
            ((first.revoke_email, second.revoke_email), "revoked"),
        ]:
            barrier = Barrier(2, timeout=5)

            def change(operation):
                barrier.wait()
                return operation(OWNER, EMAIL)

            assert sorted(pool.map(change, operations)) == [False, True]
            row, = second.list_emails(OWNER)
            assert row["status"] == status


@pytest.mark.parametrize("email", [
    None, "", "member", "member@example", "member@-example.test", "member@example-.test",
    "member@example..test", "member@example_test", ".member@example.test", "m..b@example.test",
    "member@example.test\n", "member@example.test\x00", "Member <member@example.test>",
    "ｍember@example.test", "a" * 65 + "@example.test", "a@" + "b" * 64 + ".test",
    "a@" + ".".join(["b" * 63] * 4), " " * 512 + EMAIL,
])
def test_invalid_emails_are_rejected_for_writes_and_match_no_owner(clients, email):
    first, second, _, _ = clients
    assert first.register_email(OWNER, EMAIL)
    with pytest.raises(SlackRegistryError, match="^invalid_email$"):
        first.register_email(OWNER, email)
    with pytest.raises(SlackRegistryError, match="^invalid_email$"):
        second.revoke_email(OWNER, email)
    assert second.email_owners(email, workspace_id=WORKSPACE) == ()
    row, = second.list_emails(OWNER)
    assert row["status"] == "active"


@pytest.mark.parametrize("owner", [None, "", " " + OWNER, OWNER + "\x00", "a" * 256])
def test_invalid_owner_subjects_are_rejected(clients, owner):
    first, second, _, _ = clients
    with pytest.raises(SlackRegistryError, match="^invalid_owner_subject$"):
        first.register_email(owner, EMAIL)
    with pytest.raises(SlackRegistryError, match="^invalid_owner_subject$"):
        second.revoke_email(owner, EMAIL)
    with pytest.raises(SlackRegistryError, match="^invalid_owner_subject$"):
        second.list_emails(owner)
    assert second.email_owners(EMAIL, workspace_id=WORKSPACE) == ()
