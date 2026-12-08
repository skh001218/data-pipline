"""Candidate operator design for authenticated Data-Pipline requests."""

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, replace
from enum import StrEnum
from time import monotonic
from typing import Literal

from .adapters import CliAdapter
from .confirmation import PendingConfirmations
from .offline_adapter import DraftError, Failure, ScriptedAdapter
from .planning import (
    ApprovalCardInput, PlanningScope, Question, Requestion, ReviewEnded, answer_questions, plan_request,
)
from .slack_user_gate import Denial, RequestKind, SlackRequest, SlackUserGate
from .source_scope import ConnectedSource, ScopeDecision, authorize_source


_TOPIC = Question("topic_metric", "어떤 주제나 지표의 마트를 만들까요? 예: 일별 주문 수", ())
_BARE_REQUEST = re.compile(
    r"(?:(?:데이터\s*)?마트\s*(?:를\s*)?(?:하나\s*)?"
    r"(?:(?:만들어|만들고\s*싶어요|만들기|생성|설계)\s*(?:줘요?|주세요|해\s*(?:줘요?|주세요))?)?"
    r"|(?:(?:please\s+)?(?:create|design|build|make)\s+(?:(?:a|the)\s+)?(?:new\s+)?)?"
    r"(?:data\s+)?mart(?:\s+please)?)",
    re.IGNORECASE,
)
_UNAVAILABLE = Failure(DraftError.DATA_UNAVAILABLE)
_MISSING_STEP = ScopeDecision("이어서 설계할 요청이 없어요. 새로 요청해 주세요")


@dataclass(frozen=True)
class DesignContext:
    """Verified Slack actor and structured source selectors from trusted ingress."""

    user_id: str
    channel_id: str
    source_id: str | None
    relations: tuple[str, ...]
    metrics: tuple[str, ...] = ()
    thread_id: str | None = None

    def __post_init__(self) -> None:
        if any("\0" in value for value in (self.user_id, self.channel_id, self.thread_id) if value is not None):
            raise ValueError("Design actor identifiers must be NUL-free.")

    @property
    def actor_key(self) -> tuple[str, str]:
        if self.thread_id is not None:
            # NUL separates channel and thread within the store's two-part key.
            return f"{self.channel_id}\0{self.thread_id}", self.user_id
        return self.channel_id, self.user_id


class DesignStatus(StrEnum):
    CLARIFY = "clarification_required"
    REVIEW = "review_required"
    VALIDATED = "draft_validated"
    DENIED = "denied"
    ENDED = "design_ended"


@dataclass(frozen=True)
class DesignReview:
    kind: Literal["definitions", "profile", "examples"]
    questions: tuple[Question, ...]
    examples: tuple[str, ...]
    invalid_answer: bool


type DesignDetail = Denial | ScopeDecision | Failure | Question | DesignReview | ReviewEnded | ApprovalCardInput
type _StepResult = Denial | ScopeDecision | Failure | Question | Requestion | ReviewEnded | ApprovalCardInput


@dataclass(frozen=True)
class DesignTurn:
    """Trusted application result. Use model_output() at the model boundary."""

    detail: DesignDetail = field(repr=False)
    continuation: str | None = field(default=None, repr=False)
    source_version: int | None = field(default=None, repr=False, compare=False)

    def model_output(self) -> dict[str, str]:
        if isinstance(self.detail, Question):
            status = DesignStatus.CLARIFY
        elif isinstance(self.detail, DesignReview):
            status = DesignStatus.REVIEW
        elif isinstance(self.detail, ApprovalCardInput):
            status = DesignStatus.VALIDATED
        elif isinstance(self.detail, (Denial, ScopeDecision)):
            status = DesignStatus.DENIED
        else:
            status = DesignStatus.ENDED
        return {"status": status.value}


@dataclass(frozen=True)
class _Pending:
    source: ConnectedSource
    step: Question | Requestion


@dataclass(frozen=True)
class _Prepared:
    source: ConnectedSource
    advance: Callable[[], _StepResult]


class DataPipelineDesign:
    """Run design through L2 validation with an injected scripted or local CLI adapter.

    load_scope supplies a PlanningScope for the exact selected source version and
    its relations. B3 table names are literal names in that source's pinned schema.
    The application handles the returned questions, continuation, and draft.
    """

    def __init__(
        self,
        *,
        gate: SlackUserGate,
        snapshot: Callable[[str], ConnectedSource | None],
        load_scope: Callable[[ConnectedSource], PlanningScope | None],
        explorer_url: str,
        adapter: ScriptedAdapter | CliAdapter,
        clock: Callable[[], float] = monotonic,
    ) -> None:
        self._gate = gate
        self._snapshot = snapshot
        self._load_scope = load_scope
        self._explorer_url = explorer_url
        self._adapter = adapter
        self._pending = PendingConfirmations[_Pending](clock=clock, ttl=300, max_pending=128)

    def start(self, text: str, *, context: DesignContext) -> DesignTurn:
        return self._run(context, lambda: self._prepare(text, context))

    def follow_up(
        self, continuation: str, answer: str | Mapping[str, str], *, context: DesignContext
    ) -> DesignTurn:
        """Resume from an authenticated human reply using server-held review state."""
        def prepare() -> _Prepared | ScopeDecision | Failure:
            pending = self._pending.take(continuation, context.actor_key)
            if pending is None:
                return _MISSING_STEP
            return self._prepare(answer, context, pending.value)

        return self._run(context, prepare)

    def _source(self, text: str, context: DesignContext) -> ConnectedSource | ScopeDecision:
        # Preserve the version from the same read that authorized the selectors.
        observed = None

        def snapshot(source_id: str) -> ConnectedSource | None:
            nonlocal observed
            observed = self._snapshot(source_id)
            return observed

        allowed = authorize_source(
            text, source_id=context.source_id, relations=context.relations, metrics=context.metrics,
            snapshot=snapshot, explorer_url=self._explorer_url,
        )
        if isinstance(allowed, ScopeDecision):
            return allowed
        assert isinstance(observed, ConnectedSource)
        return replace(observed, tables=tuple(sorted(allowed["tables"].items())))

    def _prepare(
        self, answer: str | Mapping[str, str], context: DesignContext, pending: _Pending | None = None,
    ) -> _Prepared | ScopeDecision | Failure:
        source = self._source(answer if isinstance(answer, str) else "", context)
        if isinstance(source, ScopeDecision):
            return source
        if pending is not None and source != pending.source:
            return self._changed_source()
        if pending is not None and isinstance(pending.step, Requestion):
            step = pending.step
            answers = dict(answer) if isinstance(answer, Mapping) else {}
            return _Prepared(source, lambda: answer_questions(step, answers))
        if not isinstance(answer, str):
            return _Prepared(source, lambda: _TOPIC)
        topic = answer.strip().rstrip(" .!?。？！")
        if not topic or _BARE_REQUEST.fullmatch(topic):
            return _Prepared(source, lambda: _TOPIC)
        scope = self._scoped_planning(source)
        if scope is None:
            return _UNAVAILABLE
        return _Prepared(source, lambda: plan_request(answer, self._adapter, scope=scope))

    def _scoped_planning(self, source: ConnectedSource) -> PlanningScope | None:
        scope = self._load_scope(source)
        if scope is None:
            return None
        catalog = scope.catalog
        config = catalog.source_config
        schemas = {relation.split(".")[0] for relation, _ in source.tables}
        columns = {relation.split(".")[1]: names for relation, names in source.tables}
        tables = config.get("tables", {})
        if (config.get("source_id") != source.source_id or len(schemas) != 1
                or not tables or not tables.keys() <= columns.keys()):
            return None
        scoped_columns = {
            table: {column: kind for column, kind in catalog.columns.get(table, {}).items() if column in columns[table]}
            for table in tables
        }
        return replace(scope, catalog=replace(catalog, columns=scoped_columns))

    def _changed_source(self) -> ScopeDecision:
        return ScopeDecision("연결된 데이터가 변경되었어요. 다시 요청해 주세요", self._explorer_url)

    def _run(
        self, context: DesignContext, prepare: Callable[[], _Prepared | ScopeDecision | Failure],
    ) -> DesignTurn:
        prepared: _Prepared | ScopeDecision | Failure

        def preflight() -> None:
            nonlocal prepared
            prepared = prepare()

        def recheck(source: ConnectedSource) -> ScopeDecision | None:
            current = self._source("", context)
            if isinstance(current, ScopeDecision):
                return current
            if current != source:
                return self._changed_source()
            return None

        def advance() -> _StepResult:
            if not isinstance(prepared, _Prepared):
                return prepared
            if denied := recheck(prepared.source):
                return denied
            detail = prepared.advance()
            return recheck(prepared.source) or detail

        result = self._gate.run(
            SlackRequest(context.user_id, context.channel_id, RequestKind.CREATE),
            # Request a fresh permission read before releasing application state.
            prepare=preflight, execute=advance, publish=lambda _: None,
        )
        if isinstance(result, (Question, Requestion)):
            assert isinstance(prepared, _Prepared)
            continuation = self._pending.issue(context.actor_key, _Pending(prepared.source, result))
            # Keep the planner's mutable review internals in the server-side store.
            if isinstance(result, Requestion):
                return DesignTurn(
                    DesignReview(result.kind, result.questions, result.examples, result.invalid_answer), continuation,
                )
            return DesignTurn(result, continuation)
        if isinstance(result, ApprovalCardInput):
            assert isinstance(prepared, _Prepared)
            return DesignTurn(result, source_version=prepared.source.version)
        return DesignTurn(result)
