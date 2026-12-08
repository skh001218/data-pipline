from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from hashlib import sha256
from threading import Event
from unittest.mock import Mock

import pytest

from nl_mart.approval import Action, Actor, Outcome, Status
from nl_mart.stage2_publication_binding import (
    PublicationBinding,
    PublicationContext,
    PublicationEnrollment,
    PublicationSource,
    Stage2PublicationApproval,
    ValidatedPublicationDraft,
)


SOURCE = PublicationSource("runtime_shop_7", 3, "public.orders", "silver-generation-12")
CONTEXT = PublicationContext(Actor("channel-7", "actor-42"), "thread-16")
DIGEST = sha256(b"validated draft").hexdigest()


def binding(source=SOURCE, *, digest=DIGEST, draft_id="draft-1"):
    return PublicationBinding(
        PublicationEnrollment(source, f"gold_{source.source_id}"),
        ValidatedPublicationDraft(draft_id, source, digest),
    )


@pytest.fixture
def gate():
    reviewed = binding()
    read_current = Mock(return_value=reviewed)
    publish = Mock(return_value="published receipt")
    return Stage2PublicationApproval(read_current=read_current), read_current, publish, reviewed


def test_only_exact_approved_binding_reaches_callback_once(gate):
    approval, read_current, publish, reviewed = gate
    token = approval.prepare(CONTEXT, reviewed)
    assert isinstance(token, str)
    fresh = binding()
    read_current.return_value = fresh

    assert approval.click(token, CONTEXT, Action.CREATE, publish=publish) == "published receipt"
    assert read_current.call_count == 2
    read_current.assert_called_with(CONTEXT, "draft-1")
    publish.assert_called_once_with(CONTEXT, fresh)
    assert publish.call_args.args[1] is fresh
    assert fresh.enrollment.gold_target == "gold_runtime_shop_7"

    assert approval.click(token, CONTEXT, Action.CREATE, publish=publish) == Outcome(Status.UNAPPROVED)
    assert publish.call_count == 1


@pytest.mark.parametrize("other", [
    PublicationContext(Actor("channel-7", "other-actor"), "thread-16"),
    PublicationContext(Actor("other-channel", "actor-42"), "thread-16"),
    PublicationContext(CONTEXT.actor, "other-thread"),
])
def test_wrong_actor_channel_or_thread_cannot_use_or_consume_token(gate, other):
    approval, read_current, publish, reviewed = gate
    token = approval.prepare(CONTEXT, reviewed)

    assert approval.click(token, other, Action.CREATE, publish=publish) == Outcome(Status.UNAPPROVED)
    publish.assert_not_called()
    assert read_current.call_count == 1
    assert approval.click(token, CONTEXT, Action.CREATE, publish=publish) == "published receipt"


@pytest.mark.parametrize("current", [
    binding(replace(SOURCE, source_id="other_shop")),
    binding(replace(SOURCE, version=4)),
    binding(replace(SOURCE, relation="public.other_orders")),
    binding(replace(SOURCE, silver_identity="silver-generation-13")),
    binding(digest=sha256(b"another validated draft").hexdigest()),
    binding(draft_id="other-draft"),
    None,
])
def test_stale_review_or_approval_fails_closed(gate, current):
    approval, read_current, publish, reviewed = gate
    token = approval.prepare(CONTEXT, reviewed)
    read_current.return_value = current

    assert approval.prepare(CONTEXT, reviewed) == Outcome(Status.CHANGED)
    assert approval.click(token, CONTEXT, Action.CREATE, publish=publish) == Outcome(Status.CHANGED)
    read_current.return_value = reviewed
    assert approval.click(token, CONTEXT, Action.CREATE, publish=publish) == Outcome(Status.UNAPPROVED)
    publish.assert_not_called()


def test_unavailable_authoritative_lookup_blocks_callback(gate):
    approval, read_current, publish, reviewed = gate
    token = approval.prepare(CONTEXT, reviewed)
    read_current.side_effect = OSError("lookup unavailable")

    assert approval.prepare(CONTEXT, reviewed) == Outcome(Status.FAILED)
    assert approval.click(token, CONTEXT, Action.CREATE, publish=publish) == Outcome(Status.FAILED)
    publish.assert_not_called()


@pytest.mark.parametrize("expires_during_lookup", [False, True])
def test_expiry_at_callback_boundary(expires_during_lookup):
    reviewed = binding()
    clock = Mock(return_value=10.0)
    read_current = Mock(return_value=reviewed)
    publish = Mock()
    approval = Stage2PublicationApproval(read_current=read_current, clock=clock, ttl=5)
    token = approval.prepare(CONTEXT, reviewed)

    def read_at_expiry(context, draft_id):
        clock.return_value = 15.0
        return reviewed

    if expires_during_lookup:
        clock.return_value = 14.0
        read_current.side_effect = read_at_expiry
    else:
        clock.return_value = 15.0

    assert approval.click(token, CONTEXT, Action.CREATE, publish=publish) == Outcome(Status.UNAPPROVED)
    assert read_current.call_count == (2 if expires_during_lookup else 1)
    publish.assert_not_called()


@pytest.mark.parametrize("action, status", [
    (Action.REVISE, Status.REVISE), (Action.CANCEL, Status.CANCELLED),
])
def test_non_create_action_consumes_token_without_publication(gate, action, status):
    approval, _, publish, reviewed = gate
    token = approval.prepare(CONTEXT, reviewed)

    assert approval.click(token, CONTEXT, Action.CREATE.value, publish=publish) == Outcome(Status.UNAPPROVED)
    assert approval.click(token, CONTEXT, action, publish=publish) == Outcome(status)
    assert approval.click(token, CONTEXT, Action.CREATE, publish=publish) == Outcome(Status.UNAPPROVED)
    publish.assert_not_called()


def test_callback_failure_does_not_allow_replay(gate):
    approval, _, publish, reviewed = gate
    token = approval.prepare(CONTEXT, reviewed)
    publish.side_effect = RuntimeError("publisher failed")

    with pytest.raises(RuntimeError, match="publisher failed"):
        approval.click(token, CONTEXT, Action.CREATE, publish=publish)
    assert approval.click(token, CONTEXT, Action.CREATE, publish=publish) == Outcome(Status.UNAPPROVED)
    assert publish.call_count == 1


def test_concurrent_click_cannot_reuse_approval_during_fresh_lookup(gate):
    approval, read_current, publish, reviewed = gate
    token = approval.prepare(CONTEXT, reviewed)
    checking = Event()
    release = Event()

    def blocked_lookup(context, draft_id):
        checking.set()
        assert release.wait(5)
        return reviewed

    read_current.side_effect = blocked_lookup
    with ThreadPoolExecutor(max_workers=1) as executor:
        first = executor.submit(approval.click, token, CONTEXT, Action.CREATE, publish=publish)
        try:
            assert checking.wait(5)
            assert approval.click(token, CONTEXT, Action.CREATE, publish=publish) == Outcome(Status.UNAPPROVED)
            publish.assert_not_called()
        finally:
            release.set()
        assert first.result(timeout=5) == "published receipt"
    publish.assert_called_once_with(CONTEXT, reviewed)


@pytest.mark.parametrize("version", [True, 0, -1, "3", 3.0, None])
def test_registered_version_requires_positive_integer(version):
    with pytest.raises(ValueError, match="registered version"):
        replace(SOURCE, version=version)


@pytest.mark.parametrize("changes", [
    {"source_id": ""}, {"source_id": "shop;other"}, {"source_id": "shop.other"},
    {"relation": "orders"}, {"relation": "public.orders,public.other"},
    {"silver_identity": ""}, {"silver_identity": "silver\0other"},
])
def test_source_evidence_requires_exact_nonempty_fields(changes):
    with pytest.raises(ValueError):
        replace(SOURCE, **changes)


@pytest.mark.parametrize("target", [
    "gold_other_shop", "public.gold_runtime_shop_7", "gold_runtime_shop_7 ",
    "gold_runtime_shop_7,gold_other_shop", ("gold_runtime_shop_7",), None,
])
def test_enrollment_requires_exact_single_target(target):
    with pytest.raises(ValueError, match="exact gold schema"):
        PublicationEnrollment(SOURCE, target)


def test_runtime_enrollments_preserve_case_and_hyphen_distinctions(gate):
    approval, read_current, publish, _ = gate
    source_ids = ("Tenant-A", "tenant-a", "Tenant_A")
    for source_id in source_ids:
        reviewed = binding(replace(SOURCE, source_id=source_id))
        read_current.return_value = reviewed
        token = approval.prepare(CONTEXT, reviewed)
        assert approval.click(token, CONTEXT, Action.CREATE, publish=publish) == "published receipt"

    observed = [call.args[1].enrollment.gold_target for call in publish.call_args_list]
    assert observed == [f"gold_{source_id}" for source_id in source_ids]
    with pytest.raises(ValueError, match="exact gold schema"):
        PublicationEnrollment(replace(SOURCE, source_id="Tenant-A"), "gold_tenant_a")


@pytest.mark.parametrize("max_source_id", ["a" * 58, "é" * 29])
def test_enrollment_checks_full_identifier_byte_length(max_source_id):
    approved = binding(replace(SOURCE, source_id=max_source_id))
    assert len(approved.enrollment.gold_target.encode("utf-8")) == 63
    with pytest.raises(ValueError, match="byte limit"):
        binding(replace(SOURCE, source_id=max_source_id + "a"))


def test_draft_cannot_supply_enrollment_or_bind_another_source(gate):
    approval, _, _, reviewed = gate
    assert approval.prepare(CONTEXT, reviewed.draft) == Outcome(Status.INVALID)
    with pytest.raises(ValueError, match="same source"):
        PublicationBinding(reviewed.enrollment, replace(reviewed.draft, source=replace(SOURCE, version=2)))
    with pytest.raises(ValueError, match="SHA-256 digest"):
        replace(reviewed.draft, digest="model supplied digest")
