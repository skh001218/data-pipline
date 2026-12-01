"""Offline L3 approval gate for validated L2 operator drafts."""

import json
import logging
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, replace
from datetime import UTC, date, datetime
from enum import StrEnum
from hashlib import sha256
from threading import Lock
from time import monotonic
from uuid import uuid4

from generalization.source_v2.validator import validate

from .card_preview import CardPreview, SyntheticCardPreview
from .confirmation import Pending, PendingConfirmations
from .custom_sql import (
    MART_NAME, UNREVIEWED, PinnedSql, SqlDraft, SqlEvidence, SqlState,
    check_draft as check_sql_draft, check_integrity, pin, review_settings,
)
from .draft_validation import OPERATORS
from .local_publication import LocalMartStore, MartTarget, PublicationUnknown
from .offline_adapter import RawResponse, parse_object
from .planning import ApprovalCardInput
from .sql_allowlist import SqlRejected
from .sql_sample import Sample, validate_sample


class Action(StrEnum):
    CREATE = "만들기"
    REVISE = "수정"
    CANCEL = "취소"


class Status(StrEnum):
    DENIED = "denied"
    UNAPPROVED = "unapproved_or_expired"
    CHANGED = "content_changed"
    INVALID = "invalid_draft"
    REVISE = "revise"
    CANCELLED = "cancelled"
    DUPLICATE = "recommend_existing"
    BUSY = "busy"
    LIMIT = "daily_limit"
    QUEUED = "queued"
    PINNED = "pinned"
    FAILED = "failed"
    PUBLISHED = "published"
    PUBLISHED_WITH_WARNING = "published_with_warning"
    PUBLICATION_UNKNOWN = "publication_unknown"


@dataclass(frozen=True)
class Actor:
    channel_id: str
    user_id: str

    @property
    def context(self) -> tuple[str, str]:
        return self.channel_id, self.user_id


@dataclass(frozen=True)
class Outcome:
    status: Status
    recommended_mart: str | None = None
    reason: str | None = None
    detail: str = ""


@dataclass(frozen=True)
class Completion:
    approval_token: str
    actor: Actor
    target: MartTarget
    outcome: Outcome


@dataclass(frozen=True)
class ApprovalCard:
    token: str
    interpretation: str
    route: str
    mart_json: str
    definitions: tuple[tuple[str, str], ...]
    profile_answers: tuple[tuple[str, str], ...]
    examples: tuple[str, ...]
    validation: str
    preview: CardPreview
    joins: tuple[str, ...] = ()
    actions: tuple[Action, ...] = tuple(Action)
    sql: str | None = None
    cross_sql: str | None = None
    approval_digest: str | None = None

    @property
    def preview_display(self) -> tuple[str, ...]:
        return (
            f"표본 결과 · {self.preview.sample_scope}",
            *self.preview.sample_rows,
            f"예상 실행 시간 · {self.preview.estimated_time}",
        )

    @property
    def mart(self) -> dict:
        return json.loads(self.mart_json)


@dataclass(frozen=True)
class _Approval:
    draft_id: str
    digest: bytes
    target: MartTarget
    signature: str


@dataclass(frozen=True)
class _SqlApproval:
    draft_id: str
    evidence: SqlEvidence
    digest: str


class _Blocked(Exception):
    def __init__(self, status: Status) -> None:
        self.status = status


def _validated_config(draft: ApprovalCardInput) -> dict | None:
    try:
        config = parse_object(RawResponse(draft.settings_json))
        if (isinstance(config, dict) and not validate(config) and len(config.get("marts", [])) == 1
                and config["marts"][0]["op"] in OPERATORS):
            return config
    except (TypeError, ValueError):
        return None
    return None


def _digest(draft: ApprovalCardInput, preview: CardPreview) -> bytes:
    content = (asdict(draft), asdict(preview))
    return sha256(json.dumps(content, sort_keys=True, ensure_ascii=True).encode()).digest()


def _signature(mart: dict) -> str:
    op = mart["op"]
    if op == "sequence":
        measures = mart["steps"]
    elif op == "recurrence":
        measures = [mart["start"], mart["again"]]
    elif op == "ratio":
        measures = [mart["numerator"], mart["denominator"]]
    elif op == "aggregate":
        measures = sorted(mart["measures"])
    else:
        measures = [mart["measure"]]
    grains = sorted(mart.get("grains", ())) or [mart.get("cohort_grain")]
    return json.dumps([op, measures, grains, sorted(mart.get("by", ()))], sort_keys=True)


def _utc_day() -> date:
    return datetime.now(UTC).date()


class ApprovalFlow:
    """One server process owns approvals and usage reservations for its workers."""

    def __init__(
        self,
        *,
        allowed_channels: Iterable[str],
        allowed_users: Iterable[str],
        read_draft: Callable[[str], ApprovalCardInput | SqlDraft | None],
        existing_marts: Callable[[str], Iterable[dict]],
        build: Callable[[ApprovalCardInput], bytes],
        check_candidate: Callable[[ApprovalCardInput, bytes], None],
        store: LocalMartStore,
        notify: Callable[[Completion], None],
        preview: SyntheticCardPreview | None = None,
        daily_limit: int = 5,
        ttl: float = 300,
        max_pending: int = 128,
        clock: Callable[[], float] = monotonic,
        day: Callable[[], date] = _utc_day,
        enable_synthetic_sql: bool = False,
    ) -> None:
        if type(daily_limit) is not int or daily_limit < 1:
            raise ValueError("daily_limit must be a positive integer.")
        self._channels = frozenset(allowed_channels)
        self._users = frozenset(allowed_users)
        self._read_draft = read_draft
        self._existing_marts = existing_marts
        self._build = build
        self._check_candidate = check_candidate
        self._store = store
        self._notify = notify
        self._preview = preview if preview is not None else SyntheticCardPreview()
        self._daily_limit = daily_limit
        self._clock = clock
        self._day = day
        self._sql_enabled = enable_synthetic_sql is True
        self._sql_pinned: tuple[str, PinnedSql] | None = None
        self._pending = PendingConfirmations[_Approval | _SqlApproval](clock=clock, ttl=ttl, max_pending=max_pending)
        self._lock = Lock()
        self._active_token: str | None = None
        self._reservation_day: date | None = None
        self._reservations = 0
        self._published: dict[str, dict[str, str]] = {}
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="nl-mart")

    def close(self) -> None:
        self._pool.shutdown()

    def _allowed(self, actor: Actor) -> bool:
        return actor.channel_id in self._channels and actor.user_id in self._users

    def _recommend(self, approval: _Approval) -> str | None:
        source_id = approval.target.source_id
        existing = self._published.get(source_id, {})
        for name, signature in existing.items():
            if signature == approval.signature:
                return name
        for mart in self._existing_marts(source_id):
            if mart["op"] in OPERATORS and _signature(mart) == approval.signature:
                return mart["name"]
        return None

    def prepare(self, draft_id: str, actor: Actor) -> ApprovalCard | Outcome:
        """Load the trusted L2 result and issue a card for the requesting context."""
        if not self._allowed(actor):
            return Outcome(Status.DENIED)
        try:
            draft = self._read_draft(draft_id)
        except Exception:
            return Outcome(Status.FAILED)
        if self._sql_enabled and type(draft) is SqlDraft:
            return self._prepare_sql(draft_id, actor, draft)
        if not isinstance(draft, ApprovalCardInput) or draft.route != "operator":
            return Outcome(Status.INVALID)
        config = _validated_config(draft)
        if config is None:
            return Outcome(Status.INVALID)
        mart = config["marts"][0]
        try:
            preview = self._preview.for_validated_config(config)
        except Exception:
            return Outcome(Status.FAILED)
        approval = _Approval(draft_id, _digest(draft, preview), MartTarget(config["source_id"], mart["name"]),
                             _signature(mart))
        with self._lock:
            try:
                recommendation = self._recommend(approval)
            except Exception:
                return Outcome(Status.FAILED)
            if recommendation is not None:
                return Outcome(Status.DUPLICATE, recommendation)
            token = self._pending.issue(actor.context, approval)
        return ApprovalCard(token, draft.interpretation, draft.route, json.dumps(mart, ensure_ascii=False),
                            draft.confirmed_definitions, draft.profile_answers, draft.example_rows,
                            draft.validation, preview)

    def _prepare_sql(self, draft_id: str, actor: Actor, draft: SqlDraft) -> ApprovalCard | Outcome:
        with self._lock:
            if self._sql_duplicate(draft_id, draft):
                return Outcome(Status.DUPLICATE, MART_NAME)
        try:
            evidence = check_sql_draft(draft)
        except SqlRejected as error:
            return Outcome(Status.INVALID, reason=error.code, detail=error.detail)
        except Exception:
            return Outcome(Status.FAILED)

        submission = _SqlApproval(draft_id, evidence, evidence.digest)
        with self._lock:
            if self._sql_duplicate(draft_id, draft):
                return Outcome(Status.DUPLICATE, MART_NAME)
            token = self._pending.issue(actor.context, submission)
        mart = {"name": MART_NAME, "op": "custom", "grain": "month", "key": ["month"],
                "sql_sha256": draft.sql_sha256, "label": UNREVIEWED, "state": SqlState.DRAFT}
        return ApprovalCard(
            token, draft.interpretation, "sql", json.dumps(mart, ensure_ascii=False),
            draft.definitions, (), evidence.examples, evidence.validation, evidence.preview,
            joins=evidence.sample.joins,
            sql=draft.sql.decode("ascii"), cross_sql=draft.cross_sql.decode("ascii"),
            approval_digest=submission.digest,
        )

    def _sql_duplicate(self, draft_id: str, draft: SqlDraft) -> bool:
        if self._sql_pinned is None:
            return False
        current_id, pinned = self._sql_pinned
        return current_id != draft_id or pinned.evidence.draft.sql == draft.sql

    def _pin_sql(self, approval: _SqlApproval, actor: Actor) -> Outcome:
        try:
            draft = self._read_draft(approval.draft_id)
            if (type(draft) is not SqlDraft or draft != approval.evidence.draft
                    or approval.digest != approval.evidence.digest):
                return Outcome(Status.CHANGED)
            if self._sql_duplicate(approval.draft_id, draft):
                return Outcome(Status.DUPLICATE, MART_NAME)
            self._sql_pinned = (approval.draft_id, pin(approval.evidence, actor.context))
        except Exception:
            return Outcome(Status.FAILED)
        return Outcome(Status.PINNED)

    def pinned_sql(self, actor: Actor) -> PinnedSql | None:
        with self._lock:
            if self._sql_pinned is not None and self._allowed(actor):
                pinned = self._sql_pinned[1]
                if pinned.context == actor.context:
                    return pinned
        return None

    def _approved_sql(self, actor: Actor, digest: str) -> tuple[str, PinnedSql]:
        if self._sql_pinned is None or not self._allowed(actor):
            raise SqlRejected("unapproved_sql")
        draft_id, pinned = self._sql_pinned
        if pinned.context != actor.context or pinned.approved_digest != digest:
            raise SqlRejected("unapproved_sql")
        check_integrity(pinned, pinned.evidence.draft.sql)
        return draft_id, pinned

    def refresh_sql(self, actor: Actor, digest: str, sql: bytes) -> Sample:
        """Recompute the full synthetic window with the approved byte sequence."""
        with self._lock:
            _, pinned = self._approved_sql(actor, digest)
            check_integrity(pinned, sql)
            return validate_sample(pinned.evidence.draft.sql, pinned.evidence.draft.cross_sql)

    def review_sql(self, actor: Actor, digest: str) -> PinnedSql:
        with self._lock:
            draft_id, pinned = self._approved_sql(actor, digest)
            if pinned.state is not SqlState.PINNED:
                raise SqlRejected("sql_state")
            reviewed = replace(pinned, state=SqlState.REVIEWED, settings_json=review_settings(pinned))
            self._sql_pinned = (draft_id, reviewed)
            return reviewed

    def promote_sql(self, actor: Actor, digest: str, pattern: str) -> PinnedSql:
        """Record the human decision to promote a reviewed pattern."""
        with self._lock:
            draft_id, pinned = self._approved_sql(actor, digest)
            if pinned.state is not SqlState.REVIEWED:
                raise SqlRejected("sql_state")
            if type(pattern) is not str or not 1 <= len(pattern.strip()) <= 160:
                raise SqlRejected("promotion_pattern")
            promoted = replace(pinned, state=SqlState.PROMOTED, promotion=pattern.strip())
            self._sql_pinned = (draft_id, promoted)
            return promoted

    def _unchanged(self, approval: _Approval) -> ApprovalCardInput:
        current = self._read_draft(approval.draft_id)
        if not isinstance(current, ApprovalCardInput) or current.route != "operator":
            raise _Blocked(Status.CHANGED)
        config = _validated_config(current)
        if config is None or _digest(current, self._preview.for_validated_config(config)) != approval.digest:
            raise _Blocked(Status.CHANGED)
        return current

    def click(self, token: str, actor: Actor, action: Action) -> Outcome:
        """Accept only the token from the interaction. Load settings on the server."""
        if not self._allowed(actor):
            return Outcome(Status.DENIED)
        if not isinstance(action, Action):
            return Outcome(Status.UNAPPROVED)
        with self._lock:
            pending = self._pending.take(token, actor.context)
            if pending is None:
                return Outcome(Status.UNAPPROVED)
            if action is Action.REVISE:
                return Outcome(Status.REVISE)
            if action is Action.CANCEL:
                return Outcome(Status.CANCELLED)

            if isinstance(pending.value, _SqlApproval):
                return self._pin_sql(pending.value, actor)

            try:
                self._unchanged(pending.value)
                recommendation = self._recommend(pending.value)
            except _Blocked as error:
                return Outcome(error.status)
            except Exception:
                return Outcome(Status.FAILED)

            if recommendation is not None:
                return Outcome(Status.DUPLICATE, recommendation)
            if self._active_token is not None:
                return Outcome(Status.BUSY)
            today = self._day()
            if self._reservation_day != today:
                self._reservation_day, self._reservations = today, 0
            if self._reservations >= self._daily_limit:
                return Outcome(Status.LIMIT)
            self._active_token = token
            self._reservations += 1
            try:
                self._pool.submit(self._run, token, actor, pending)
            except RuntimeError:
                self._active_token = None
                self._reservations -= 1
                return Outcome(Status.FAILED)
            return Outcome(Status.QUEUED)

    def _execute(self, pending: Pending[_Approval]) -> Outcome:
        approval = pending.value
        with self._lock:
            recommendation = self._recommend(approval)
        draft = self._unchanged(approval)
        if self._clock() >= pending.expires_at:
            raise _Blocked(Status.UNAPPROVED)
        if recommendation is not None:
            return Outcome(Status.DUPLICATE, recommendation)

        artifact = self._build(draft)
        self._check_candidate(draft, artifact)
        def check_before_commit() -> None:
            self._unchanged(approval)

        warning = self._store.publish(
            approval.target, uuid4().hex, draft.settings_json, artifact,
            before_commit=check_before_commit,
        )
        return Outcome(Status.PUBLISHED_WITH_WARNING if warning else Status.PUBLISHED)

    def _run(self, token: str, actor: Actor, pending: Pending[_Approval]) -> None:
        with self._lock:
            if self._active_token != token:
                return
        approval = pending.value
        try:
            outcome = self._execute(pending)
        except _Blocked as error:
            outcome = Outcome(error.status)
        except PublicationUnknown:
            outcome = Outcome(Status.PUBLICATION_UNKNOWN)
        except Exception:
            outcome = Outcome(Status.FAILED)

        with self._lock:
            if outcome.status in (Status.PUBLISHED, Status.PUBLISHED_WITH_WARNING):
                self._published.setdefault(approval.target.source_id, {})[approval.target.name] = approval.signature
            self._active_token = None
        try:
            self._notify(Completion(token, actor, approval.target, outcome))
        except Exception:
            logging.getLogger(__name__).warning("Mart completion delivery failed.")
