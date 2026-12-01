"""H-01 and H-13 through the real L2 review and local manifest boundary."""

import json
import socket
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, replace
from datetime import date, timedelta
from queue import Queue
from threading import Barrier, Event, get_ident
from types import SimpleNamespace

import pytest

from _locks import HeldLock
from generalization.source_v2.mart_candidate_gate import FailedMartCandidate, gate_candidate_grain
from lake_io import local
from lake_io.policy import DatasetPolicy, fault_dataset
from nl_mart.adapters import ApiAdapter, CliAdapter
from nl_mart.approval import Action, Actor, ApprovalCard, ApprovalFlow, Outcome, Status
from nl_mart.local_publication import LocalMartStore, MartTarget
from nl_mart.offline_adapter import ScriptedAdapter
from nl_mart.planning import ApprovalCardInput, Requestion, answer_questions, plan_request
from test_nl_mart_l2 import (
    AGGREGATE, DEFINITION_ANSWERS, REVENUE, ROWS, finish_profile, response, scope,
)


ACTOR = Actor("test-allowed-channel", "test-owner")
TARGET = MartTarget("synthetic_l2", AGGREGATE["name"])
DATASET = fault_dataset("e" * 64, "eval")
PAYLOAD = b'[["2026-11-29", 2], ["2026-11-30", 3]]'
DUPLICATE_KEYS = b'[["2026-11-29", 2], ["2026-11-29", 3]]'
PRIOR = b"synthetic previous publication"


@pytest.fixture(autouse=True)
def no_external_boundaries(monkeypatch):
    attempts = []

    def forbidden(*args, **kwargs):
        attempts.append("unexpected external call")
        raise AssertionError(attempts[-1])

    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(socket, "getaddrinfo", forbidden)
    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(socket.socket, "connect_ex", forbidden)
    monkeypatch.setattr(subprocess, "Popen", forbidden)
    monkeypatch.setattr(sqlite3, "connect", forbidden)
    monkeypatch.setitem(sys.modules, "psycopg", SimpleNamespace(connect=forbidden))
    monkeypatch.setattr(CliAdapter, "respond", forbidden)
    monkeypatch.setattr(ApiAdapter, "respond", forbidden)
    yield
    assert attempts == []


@pytest.fixture
def planned(scope):
    backend = ScriptedAdapter([response()])
    step = plan_request("일별 이벤트 수 마트 만들어 줘", backend, scope=scope)
    assert isinstance(step, Requestion)
    draft = finish_profile(step)
    assert isinstance(draft, ApprovalCardInput)
    assert len(backend.requests) == 1
    return draft


def change_settings(draft, **changes):
    config = json.loads(draft.settings_json)
    config["marts"][0].update(changes)
    return replace(draft, settings_json=json.dumps(config, ensure_ascii=False, sort_keys=True))


@pytest.fixture
def harness(tmp_path, monkeypatch, planned):
    backend = local.LocalBackend(tmp_path, policy=DatasetPolicy("fault_test", "e" * 64))
    store = LocalMartStore(backend, DATASET, HeldLock)
    state = SimpleNamespace(
        drafts={"one": planned}, builds=[], publications=[], checks=[],
        failures=set(), catalog={}, done=Queue(), now=0, today=date(2026, 12, 1),
        after_build=lambda: None, before_notify=lambda completion: None,
    )
    publish = store.publish

    def publish_spy(*args, **kwargs):
        state.publications.append(args[0])
        return publish(*args, **kwargs)

    monkeypatch.setattr(store, "publish", publish_spy)

    def build(draft):
        state.builds.append((draft, get_ident()))
        state.after_build()
        if "build" in state.failures:
            raise RuntimeError("synthetic build failure")
        return DUPLICATE_KEYS if "check" in state.failures else PAYLOAD

    def check(draft, artifact):
        state.checks.append((draft, artifact))
        rows = json.loads(artifact)
        if not 1 <= len(rows) <= 4 or any(day is None or count is None for day, count in rows):
            raise ValueError("synthetic row count or NULL violation")
        keys = tuple((day,) for day, _ in rows)
        if isinstance(gate_candidate_grain(keys, on_unique=len), FailedMartCandidate):
            raise ValueError("duplicate candidate grain")

    def notify(completion):
        state.before_notify(completion)
        state.done.put(completion)

    flow = ApprovalFlow(
        allowed_channels=(ACTOR.channel_id, "other-allowed-channel"),
        allowed_users=(ACTOR.user_id, "other-allowed-user"),
        read_draft=state.drafts.get,
        existing_marts=lambda source_id: state.catalog.get(source_id, ()),
        build=build, check_candidate=check, store=store, notify=notify,
        ttl=10, clock=lambda: state.now, day=lambda: state.today, daily_limit=1,
    )

    def seed_prior():
        publish(TARGET, "previous", planned.settings_json, PRIOR, before_commit=lambda: None)
        return store.manifest(TARGET)

    state.flow, state.store, state.backend, state.seed_prior = flow, store, backend, seed_prior
    yield state
    flow.close()


def assert_no_work(h):
    assert h.builds == h.checks == h.publications == []
    assert h.done.empty()


def test_H01_card_has_review_details_and_does_no_work_before_create(harness, planned):
    h = harness
    card = h.flow.prepare("one", ACTOR)
    assert isinstance(card, ApprovalCard)
    assert card.mart == AGGREGATE
    assert card.interpretation == planned.interpretation
    assert card.route == "operator"
    assert card.examples == ROWS
    assert card.profile_answers == planned.profile_answers
    assert card.validation == planned.validation
    assert card.actions == (Action.CREATE, Action.REVISE, Action.CANCEL)
    assert card.joins == ()
    assert card.preview.sample_rows == ("2026-11-29  event_count=2", "2026-11-30  event_count=3")
    assert "전체 실행 미측정" in card.preview.estimated_time
    assert "SYNTHETIC_SECRET_NAME" not in repr(asdict(card))
    assert h.flow.click("unknown", ACTOR, Action.CREATE) == Outcome(Status.UNAPPROVED)
    assert h.flow.click(card.token, ACTOR, "만들기") == Outcome(Status.UNAPPROVED)
    assert_no_work(h)
    assert h.store.manifest(TARGET) is None

    started, release = Event(), Event()

    def pause():
        started.set()
        assert release.wait(5)

    h.after_build = pause
    try:
        assert h.flow.click(card.token, ACTOR, Action.CREATE) == Outcome(Status.QUEUED)
        assert started.wait(5)
        [(built_draft, worker_id)] = h.builds
        assert built_draft == planned and worker_id != get_ident()
        assert h.store.manifest(TARGET) is None and h.done.empty()
    finally:
        release.set()
    completion = h.done.get(timeout=5)
    assert (completion.approval_token, completion.actor, completion.target, completion.outcome) == (
        card.token, ACTOR, TARGET, Outcome(Status.PUBLISHED),
    )
    files = {p.name: p.read_bytes() for p in h.backend.files_of(h.store.manifest(TARGET))}
    assert files == {"settings.json": planned.settings_json.encode(), "result.bin": PAYLOAD}
    assert h.checks == [(planned, PAYLOAD)]
    assert h.publications == [TARGET]


def test_card_projects_confirmed_business_definitions(harness, scope):
    step = plan_request("일별 매출", ScriptedAdapter([response(REVENUE)]), scope=scope)
    assert isinstance(step, Requestion) and step.kind == "definitions"
    draft = finish_profile(answer_questions(step, DEFINITION_ANSWERS))
    harness.drafts["revenue"] = draft
    card = harness.flow.prepare("revenue", ACTOR)
    assert isinstance(card, ApprovalCard)
    assert dict(card.definitions) == DEFINITION_ANSWERS
    assert_no_work(harness)


@pytest.mark.parametrize("actor, status", [
    (Actor("not-allowed", ACTOR.user_id), Status.DENIED),
    (Actor(ACTOR.channel_id, "not-allowed"), Status.DENIED),
    (Actor("other-allowed-channel", ACTOR.user_id), Status.UNAPPROVED),
    (Actor(ACTOR.channel_id, "other-allowed-user"), Status.UNAPPROVED),
])
def test_other_context_cannot_consume_or_execute(harness, actor, status):
    h = harness
    if status is Status.DENIED:
        assert h.flow.prepare("one", actor) == Outcome(Status.DENIED)
    card = h.flow.prepare("one", ACTOR)
    assert h.flow.click(card.token, actor, Action.CREATE) == Outcome(status)
    assert_no_work(h)
    assert h.flow.click(card.token, ACTOR, Action.CANCEL) == Outcome(Status.CANCELLED)


@pytest.mark.parametrize("action, status", [(Action.REVISE, Status.REVISE), (Action.CANCEL, Status.CANCELLED)])
def test_revise_and_cancel_discard_token_without_build(harness, action, status):
    h = harness
    card = h.flow.prepare("one", ACTOR)
    assert h.flow.click(card.token, ACTOR, action) == Outcome(status)
    assert h.flow.click(card.token, ACTOR, Action.CREATE) == Outcome(Status.UNAPPROVED)
    assert_no_work(h)


def test_expired_at_deadline(harness):
    h = harness
    card = h.flow.prepare("one", ACTOR)
    h.now = 10
    assert h.flow.click(card.token, ACTOR, Action.CREATE) == Outcome(Status.UNAPPROVED)
    assert_no_work(h)


@pytest.mark.parametrize("changed", ["settings", "interpretation", "examples", "missing"])
def test_H13_server_checks_displayed_contents_before_build(harness, planned, changed):
    h = harness
    card = h.flow.prepare("one", ACTOR)
    h.drafts["one"] = {
        "settings": change_settings(planned, grains=["month"]),
        "interpretation": replace(planned, interpretation="다른 요구"),
        "examples": replace(planned, example_rows=("다른 합성 예시",)),
        "missing": None,
    }[changed]
    assert h.flow.click(card.token, ACTOR, Action.CREATE) == Outcome(Status.CHANGED)
    assert_no_work(h)
    assert h.store.manifest(TARGET) is None


def test_H13_twelve_simultaneous_clicks_and_replay_consume_once(harness):
    h = harness
    card = h.flow.prepare("one", ACTOR)
    barrier = Barrier(12)

    def click():
        barrier.wait(timeout=5)
        return h.flow.click(card.token, ACTOR, Action.CREATE).status

    with ThreadPoolExecutor(max_workers=12) as callers:
        results = list(callers.map(lambda _: click(), range(12)))
    assert results.count(Status.QUEUED) == 1
    assert results.count(Status.UNAPPROVED) == 11
    assert h.done.get(timeout=5).outcome.status is Status.PUBLISHED
    assert h.flow.click(card.token, ACTOR, Action.CREATE) == Outcome(Status.UNAPPROVED)
    assert len(h.builds) == len(h.checks) == len(h.publications) == 1
    assert h.done.empty()


@pytest.mark.parametrize(("state", "outcome"), [
    ("changed", Outcome(Status.CHANGED)),
    ("expired", Outcome(Status.UNAPPROVED)),
    ("duplicate", Outcome(Status.DUPLICATE, "other_monthly")),
])
def test_H13_worker_rechecks_before_build(harness, planned, state, outcome):
    h = harness
    h.drafts["two"] = change_settings(planned, name="monthly_events", grains=["month"])
    second_target = MartTarget(TARGET.source_id, "monthly_events")
    h.today -= timedelta(days=1)
    first = h.flow.prepare("one", ACTOR)
    second = h.flow.prepare("two", ACTOR)
    waiting, release = Event(), Event()

    def pause_first(completion):
        if completion.approval_token == first.token:
            waiting.set()
            assert release.wait(5)

    h.before_notify = pause_first
    try:
        assert h.flow.click(first.token, ACTOR, Action.CREATE).status is Status.QUEUED
        assert waiting.wait(5)
        h.today += timedelta(days=1)
        assert h.flow.click(second.token, ACTOR, Action.CREATE).status is Status.QUEUED
        if state == "changed":
            h.drafts["two"] = replace(h.drafts["two"], interpretation="대기 중 변경")
        elif state == "expired":
            h.now = 10
        else:
            h.catalog[TARGET.source_id] = [{**AGGREGATE, "grains": ["month"], "name": "other_monthly"}]
    finally:
        release.set()
    assert h.done.get(timeout=5).outcome.status is Status.PUBLISHED
    blocked = h.done.get(timeout=5)
    assert blocked.approval_token == second.token
    assert blocked.outcome == outcome
    assert h.store.manifest(second_target) is None
    assert len(h.builds) == len(h.publications) == 1


def test_duplicate_recommendation_rechecked_and_scoped_to_source(harness):
    h = harness
    h.catalog["different_source"] = [{**AGGREGATE, "name": "other_source_mart"}]
    card = h.flow.prepare("one", ACTOR)
    assert isinstance(card, ApprovalCard)
    h.catalog[TARGET.source_id] = [{**AGGREGATE, "name": "existing_daily"}]
    duplicate = Outcome(Status.DUPLICATE, "existing_daily")
    assert h.flow.click(card.token, ACTOR, Action.CREATE) == duplicate
    assert h.flow.prepare("one", ACTOR) == duplicate
    assert_no_work(h)


def test_busy_and_daily_cap_then_new_utc_day(harness, planned):
    h = harness
    h.drafts["two"] = change_settings(planned, name="monthly_events", grains=["month"])
    busy_card = h.flow.prepare("two", ACTOR)
    limited_card = h.flow.prepare("two", ACTOR)
    first = h.flow.prepare("one", ACTOR)
    started, release = Event(), Event()

    def pause():
        started.set()
        assert release.wait(5)

    h.after_build = pause
    try:
        assert h.flow.click(first.token, ACTOR, Action.CREATE).status is Status.QUEUED
        assert started.wait(5)
        assert h.flow.click(busy_card.token, ACTOR, Action.CREATE).status is Status.BUSY
        assert len(h.builds) == 1
        assert h.publications == []
    finally:
        release.set()
    assert h.done.get(timeout=5).outcome.status is Status.PUBLISHED
    assert h.flow.prepare("one", ACTOR) == Outcome(Status.DUPLICATE, AGGREGATE["name"])
    assert h.flow.click(limited_card.token, ACTOR, Action.CREATE).status is Status.LIMIT
    assert len(h.builds) == len(h.publications) == 1
    h.today += timedelta(days=1)
    fresh = h.flow.prepare("two", ACTOR)
    assert h.flow.click(fresh.token, ACTOR, Action.CREATE).status is Status.QUEUED
    assert h.done.get(timeout=5).outcome.status is Status.PUBLISHED
    assert len(h.builds) == len(h.publications) == 2


@pytest.mark.parametrize("failure", ["build", "check", "replace", "changed_at_commit"])
def test_failure_completion_and_previous_manifest_and_bytes_survive(harness, monkeypatch, failure):
    h = harness
    previous = h.seed_prior()
    files = h.backend.files_of(previous)
    before = [p.read_bytes() for p in files]
    card = h.flow.prepare("one", ACTOR)
    pointer = next((h.backend.data / "_manifests" / DATASET).glob("*.json"))
    previous_pointer = pointer.read_bytes()
    if failure == "replace":
        def fail_replace(source, destination):
            raise OSError("synthetic error at atomic pointer replacement")

        monkeypatch.setattr(local.os, "replace", fail_replace)
    elif failure == "changed_at_commit":
        scan = h.backend._scan_staging

        def change_while_scanning(stage):
            h.drafts["one"] = replace(h.drafts["one"], interpretation="게시 직전 변경")
            return scan(stage)

        monkeypatch.setattr(h.backend, "_scan_staging", change_while_scanning)
    else:
        h.failures.add(failure)

    assert h.flow.click(card.token, ACTOR, Action.CREATE).status is Status.QUEUED
    completion = h.done.get(timeout=5)
    expected = Status.CHANGED if failure == "changed_at_commit" else Status.FAILED
    assert completion.approval_token == card.token
    assert completion.outcome.status is expected
    assert completion.actor == ACTOR
    assert h.store.manifest(TARGET) == previous
    assert pointer.read_bytes() == previous_pointer
    assert [p.read_bytes() for p in h.backend.files_of(previous)] == before
    assert PRIOR in before
    assert len(h.builds) == 1
    assert len(h.publications) == (0 if failure in ("build", "check") else 1)
    assert h.flow.click(card.token, ACTOR, Action.CREATE).status is Status.UNAPPROVED


def test_post_commit_error_reports_visible_version_with_warning(harness, monkeypatch):
    h = harness
    previous = h.seed_prior()
    fsync = local._fsync_dir

    def fail_after_replace(path):
        if path.parent.name == "_manifests":
            raise OSError("synthetic post-commit directory sync error")
        fsync(path)

    monkeypatch.setattr(local, "_fsync_dir", fail_after_replace)
    card = h.flow.prepare("one", ACTOR)
    assert h.flow.click(card.token, ACTOR, Action.CREATE).status is Status.QUEUED
    assert h.done.get(timeout=5).outcome.status is Status.PUBLISHED_WITH_WARNING
    assert h.store.manifest(TARGET).version != previous.version


def test_sql_route_and_custom_operator_are_outside_l3(harness, planned):
    h = harness
    h.drafts["sql"] = replace(planned, route="sql")
    h.drafts["custom"] = change_settings(planned, op="custom")
    h.drafts["ambiguous"] = replace(
        planned, settings_json=planned.settings_json.replace(
            '"op":"aggregate"', '"op":"custom","op":"aggregate"'
        )
    )
    for draft_id in ("sql", "custom", "ambiguous"):
        assert h.flow.prepare(draft_id, ACTOR) == Outcome(Status.INVALID)
    assert_no_work(h)
