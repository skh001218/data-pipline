"""Target the L3 card display and fingerprint without contacting execution backends."""

import re
from datetime import date
from types import SimpleNamespace

import pytest

from nl_mart import card_preview
from nl_mart.approval import Action, Actor, ApprovalCard, ApprovalFlow, Outcome, Status
from nl_mart.card_preview import SyntheticCardPreview
from test_nl_mart_l2 import scope
from test_nl_mart_l3 import change_settings, no_external_boundaries, planned


ACTOR = Actor("preview-channel", "preview-user")
DAY_ONE, DAY_TWO = date(2026, 11, 29), date(2026, 11, 30)
DAYS = (DAY_ONE, DAY_ONE, DAY_TWO, DAY_TWO, DAY_TWO)


@pytest.fixture
def server(planned):
    state = SimpleNamespace(draft=planned, days=DAYS, contacts=[], completions=[])

    def forbidden(name):
        def contact(*args, **kwargs):
            state.contacts.append(name)
            pytest.fail(f"Unexpected contact: {name}")
        return contact

    state.flow = ApprovalFlow(
        allowed_channels=(ACTOR.channel_id,), allowed_users=(ACTOR.user_id,),
        read_draft=lambda _: state.draft, existing_marts=lambda _: (),
        build=forbidden("build"), check_candidate=forbidden("candidate check"),
        store=SimpleNamespace(publish=forbidden("publish")), notify=state.completions.append,
        preview=SyntheticCardPreview(lambda: state.days),
    )
    yield state
    state.flow.close()
    assert state.contacts == []


def test_actual_card_displays_verified_rows_and_measured_sample_basis(server):
    card = server.flow.prepare("draft", ACTOR)
    assert isinstance(card, ApprovalCard)
    assert card.preview_display[:3] == (
        "표본 결과 · 합성 UTC 일별 이벤트 5건에서 일별 건수 2행",
        "2026-11-29  event_count=2",
        "2026-11-30  event_count=3",
    )
    assert re.fullmatch(
        r"예상 실행 시간 · 표본 한정 추정 · 동일 합성 표본 1회 관측 [1-9][0-9,]* ns\. 전체 실행 미측정",
        card.preview_display[3],
    )
    assert server.flow.prepare("draft", ACTOR).preview_display == card.preview_display
    assert server.flow.click("unapproved", ACTOR, Action.CREATE) == Outcome(Status.UNAPPROVED)
    assert not server.completions
    print(*card.preview_display, sep="\n")


def test_prepare_rejects_client_sample_and_estimate_parameters(server):
    with pytest.raises(TypeError):
        server.flow.prepare("draft", ACTOR, sample_rows=("unverified",), estimated_seconds=1)


def test_unsupported_grain_displays_no_sample_or_numeric_estimate(server, monkeypatch):
    server.draft = change_settings(server.draft, grains=["month"])

    def forbidden_clock():
        pytest.fail("Unsupported draft reached the sample timer")

    monkeypatch.setattr(card_preview, "perf_counter_ns", forbidden_clock)
    card = server.flow.prepare("draft", ACTOR)
    assert isinstance(card, ApprovalCard)
    assert card.preview_display == (
        "표본 결과 · 미산출 · 지원되는 합성 일별 이벤트 건수 설정 없음",
        "예상 실행 시간 · 전체 실행 미측정",
    )


@pytest.mark.parametrize("invalid", ["oversized", "b3-rejection"])
def test_invalid_sample_never_displays_rows_or_numeric_estimate(server, monkeypatch, invalid):
    if invalid == "oversized":
        server.days = (DAY_ONE,) * 17
    else:
        check_grain = card_preview.gate_candidate_grain
        monkeypatch.setattr(
            card_preview, "gate_candidate_grain",
            lambda keys, *, on_unique: check_grain((keys[0], keys[0]), on_unique=on_unique),
        )
    card = server.flow.prepare("draft", ACTOR)
    assert isinstance(card, ApprovalCard)
    assert card.preview_display == (
        "표본 결과 · 미산출 · 합성 표본 검증 실패",
        "예상 실행 시간 · 전체 실행 미측정",
    )


def test_nonpositive_clock_delta_displays_verified_rows_without_numeric_estimate(server, monkeypatch):
    monkeypatch.setattr(card_preview, "perf_counter_ns", lambda: 1)
    card = server.flow.prepare("draft", ACTOR)
    assert isinstance(card, ApprovalCard)
    assert len(card.preview.sample_rows) == 2
    assert card.preview_display[-1] == "예상 실행 시간 · 전체 실행 미측정"


@pytest.mark.parametrize("changed", ["sample-only", "estimate-only"])
def test_hash_blocks_preview_change_with_identical_draft(server, monkeypatch, changed):
    times = iter((100, 120, 200, 220 if changed == "sample-only" else 240))
    monkeypatch.setattr(card_preview, "perf_counter_ns", lambda: next(times))
    original_draft = server.draft
    original = server.flow.prepare("draft", ACTOR)
    assert isinstance(original, ApprovalCard)
    if changed == "sample-only":
        server.days = (DAY_ONE, DAY_TWO, DAY_TWO, DAY_TWO, DAY_TWO)
    else:
        server.days = tuple(reversed(DAYS))

    assert server.flow.click(original.token, ACTOR, Action.CREATE) == Outcome(Status.CHANGED)
    assert server.draft is original_draft
    current = server.flow.prepare("draft", ACTOR)
    assert isinstance(current, ApprovalCard)
    assert original.preview.sample_scope == current.preview.sample_scope
    assert (original.preview.sample_rows != current.preview.sample_rows) == (changed == "sample-only")
    assert (original.preview.estimated_time != current.preview.estimated_time) == (changed == "estimate-only")
    assert not server.completions


def test_worker_blocks_preview_change_after_click(server, monkeypatch):
    submitted = []
    monkeypatch.setattr(server.flow._pool, "submit", lambda runner, *args: submitted.append((runner, args)))
    card = server.flow.prepare("draft", ACTOR)
    assert isinstance(card, ApprovalCard)
    assert server.flow.click(card.token, ACTOR, Action.CREATE) == Outcome(Status.QUEUED)
    server.days = (DAY_ONE, DAY_TWO)
    [(runner, args)] = submitted
    runner(*args)
    [completion] = server.completions
    assert completion.approval_token == card.token
    assert completion.outcome == Outcome(Status.CHANGED)
