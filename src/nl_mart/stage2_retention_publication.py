"""Approve an exact retention plan, observation horizon and two-table snapshot."""

from dataclasses import asdict, dataclass
from datetime import datetime
from decimal import Decimal
from time import monotonic
from typing import Literal
from uuid import uuid4
from zoneinfo import ZoneInfo

from db_explorer import stage2_silver
from db_explorer.source_jobs import SourceJobs
from db_explorer.stage2_source import SourceProvenance
from generalization.source_v2.stage2_cohort_retention import (
    RetentionPlan, prepare_cohort_retention, resolve_retention_cutoff, validate_retention_plan,
)

from .approval import Action, Outcome, Status
from .confirmation import PendingConfirmations
from .local_publication import LocalMartStore, MartTarget, PublicationUnknown
from .slack_user_gate import Denial, RequestKind, SlackRequest, SlackUserGate
from .stage2_publication_binding import PublicationContext, PublicationEnrollment, PublicationSource
from .stage2_snapshot_inputs import RegisteredSnapshot, canonical_json, digest_json, load_publication_snapshot


@dataclass(frozen=True)
class Stage2RetentionCard:
    token: str
    target: MartTarget
    gold_schema: str
    sources: tuple[SourceProvenance, ...]
    snapshot_id: str
    silver_sha256: str
    plan: RetentionPlan
    observed_at: str | None
    cutoff: str | None
    cutoff_source: Literal['observed', 'override']
    cutoff_local: str | None
    plan_digest: str


@dataclass(frozen=True)
class _ApprovedDraft:
    inputs: RegisteredSnapshot
    plan: RetentionPlan
    target: MartTarget
    enrollment: PublicationEnrollment
    cutoff: str | None
    settings_json: str


class _CommitBlocked(Exception):
    def __init__(self, status: Status) -> None:
        self.status = status


class Stage2RetentionPublication:
    """Isolated publisher: preview only one observed timestamp; compute after confirmation."""

    def __init__(self, *, jobs: SourceJobs, gate: SlackUserGate, target: MartTarget, gold_schema: str,
                 plan: RetentionPlan, store: LocalMartStore) -> None:
        self._jobs, self._gate, self._store = jobs, gate, store
        self._target, self._gold_schema, self._plan = target, gold_schema, plan
        self._pending = PendingConfirmations[_ApprovedDraft](clock=monotonic, ttl=300, max_pending=128)

    def _inputs(self, plan: RetentionPlan) -> RegisteredSnapshot:
        return load_publication_snapshot(self._jobs, self._target.source_id,
                                         (plan.cohort_relation, plan.activity_relation))

    def prepare(self, context: PublicationContext, *, cutoff_override: str | None = None) -> Stage2RetentionCard | Outcome:
        if type(context) is not PublicationContext:
            return Outcome(Status.DENIED)

        def prepare_card() -> Stage2RetentionCard | Outcome:
            plan = self._plan
            try:
                # Invalid human overrides are rejected before any data access.
                override = resolve_retention_cutoff(None, cutoff_override)
                inputs = self._inputs(plan)
                validate_retention_plan(inputs.columns, inputs.keys, inputs.edges, plan)
                snapshot_id = inputs.snapshot_id
                enrollment = PublicationEnrollment(
                    PublicationSource(self._target.source_id, inputs.provenance[0].version,
                                      plan.cohort_relation, snapshot_id), self._gold_schema,
                )
                # This sealed one-column maximum is review metadata, not a cohort result or a model input.
                observed = stage2_silver.read_stage2_observed_timestamp(
                    inputs.sources[plan.activity_relation].artifacts,
                    **inputs.projection_arguments(plan.activity_relation), column=plan.activity_timestamp,
                )
                cutoff = resolve_retention_cutoff(observed, override)
                local = datetime.fromisoformat(cutoff).astimezone(ZoneInfo(plan.timezone)).isoformat() if cutoff else None
            except (AttributeError, KeyError, OSError, OverflowError, TypeError, ValueError):
                return Outcome(Status.INVALID)
            cutoff_source: Literal['observed', 'override'] = 'override' if override is not None else 'observed'
            plan_settings = {'kind': 'cohort_retention', **asdict(plan), 'cutoff': cutoff,
                             'cutoff_source': cutoff_source, 'observed_at': observed}
            plan_digest = digest_json(plan_settings)
            settings = canonical_json({
                'target': asdict(self._target), 'gold_schema': enrollment.gold_target, 'snapshot_id': snapshot_id,
                'receipt': inputs.receipt(), 'plan': plan_settings, 'plan_digest': plan_digest,
            })
            draft = _ApprovedDraft(inputs, plan, self._target, enrollment, cutoff, settings)
            token = self._pending.issue(context._token_context, draft, replace_context=True)
            return Stage2RetentionCard(
                token, self._target, enrollment.gold_target, inputs.provenance, snapshot_id, inputs.silver_sha256,
                plan, observed, cutoff, cutoff_source, local, plan_digest,
            )

        actor = context.actor
        try:
            result = self._gate.run(SlackRequest(actor.user_id, actor.channel_id, RequestKind.CREATE), execute=prepare_card)
        except Exception:
            return Outcome(Status.FAILED)
        return Outcome(Status.DENIED) if isinstance(result, Denial) else result

    def _verify_current(self, draft: _ApprovedDraft) -> RegisteredSnapshot:
        current = self._inputs(draft.plan)
        if (self._plan != draft.plan or self._target != draft.target
                or self._gold_schema != draft.enrollment.gold_target or current != draft.inputs):
            raise _CommitBlocked(Status.CHANGED)
        return current

    def _publish(self, draft: _ApprovedDraft, context: PublicationContext, expires_at: float) -> Outcome:
        actor = context.actor
        request = SlackRequest(actor.user_id, actor.channel_id, RequestKind.APPROVAL, actor.user_id)

        def require_authority() -> None:
            if monotonic() >= expires_at:
                raise _CommitBlocked(Status.UNAPPROVED)
            if self._gate.run(request, execute=lambda: True) is not True:
                raise _CommitBlocked(Status.DENIED)

        require_authority()
        plan = draft.plan
        try:
            current = self._verify_current(draft)
            projections = validate_retention_plan(current.columns, current.keys, current.edges, plan)
            rows = {
                relation: stage2_silver.read_stage2_silver_grouped(
                    current.sources[relation].artifacts, **current.projection_arguments(relation), columns=projection,
                )
                for relation, projection in projections.items()
            }
        except (AttributeError, KeyError, OSError, TypeError, ValueError):
            raise _CommitBlocked(Status.CHANGED) from None
        result = prepare_cohort_retention(current.columns, current.keys, current.edges, plan, rows, cutoff=draft.cutoff)
        artifact = canonical_json([
            {name: format(value, 'f') if isinstance(value, Decimal) else value for name, value in row.items()}
            for row in result
        ]).encode('utf-8')

        def before_commit() -> None:
            try:
                self._verify_current(draft).assert_silver_current(plan.activity_relation)
            except (AttributeError, KeyError, OSError, TypeError, ValueError):
                raise _CommitBlocked(Status.CHANGED) from None
            require_authority()

        warning = self._store.publish(draft.target, uuid4().hex, draft.settings_json, artifact, before_commit=before_commit)
        return Outcome(Status.PUBLISHED_WITH_WARNING if warning else Status.PUBLISHED)

    def create(self, token: str, context: PublicationContext, action: Action) -> Outcome:
        if type(context) is not PublicationContext:
            return Outcome(Status.DENIED)
        if type(token) is not str or not isinstance(action, Action):
            return Outcome(Status.UNAPPROVED)
        pending = self._pending.take(token, context._token_context)
        if pending is None:
            return Outcome(Status.UNAPPROVED)
        if action is Action.REVISE:
            return Outcome(Status.REVISE)
        if action is Action.CANCEL:
            return Outcome(Status.CANCELLED)
        try:
            return self._publish(pending.value, context, pending.expires_at)
        except _CommitBlocked as blocked:
            return Outcome(blocked.status)
        except PublicationUnknown:
            return Outcome(Status.PUBLICATION_UNKNOWN)
        except Exception:
            return Outcome(Status.FAILED)
