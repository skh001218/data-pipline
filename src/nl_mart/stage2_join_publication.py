"""Publish a reviewed preaggregated join from one attested local Silver snapshot."""

from dataclasses import asdict, dataclass
from decimal import Decimal
from uuid import uuid4

from db_explorer import stage2_silver
from db_explorer.source_jobs import SourceJobs
from db_explorer.stage2_source import SourceProvenance
from generalization.source_v2.stage2_preaggregate_join import JoinPlan, prepare_preaggregate_join, validate_join_plan

from .approval import Action, Outcome, Status
from .local_publication import LocalMartStore, MartTarget, PublicationUnknown
from .slack_user_gate import Denial, RequestKind, SlackRequest, SlackUserGate

from .stage2_publication_binding import (
    PublicationBinding,
    PublicationContext,
    PublicationEnrollment,
    PublicationSource,
    Stage2PublicationApproval,
    ValidatedPublicationDraft,
)
from .stage2_snapshot_inputs import RegisteredSnapshot, canonical_json, digest_json, load_publication_snapshot


@dataclass(frozen=True)
class Stage2JoinCard:
    token: str
    target: MartTarget
    gold_schema: str
    sources: tuple[SourceProvenance, ...]
    snapshot_id: str
    silver_sha256: str
    plan: JoinPlan
    plan_digest: str


@dataclass(frozen=True)
class _Snapshot:
    plan: JoinPlan
    target: MartTarget
    inputs: RegisteredSnapshot
    projections: dict[str, tuple[str, ...]]
    settings: str
    binding: PublicationBinding


class _CommitBlocked(Exception):
    def __init__(self, status: Status):
        self.status = status


class Stage2JoinPublication:
    """Keep plans and enrollment server-owned; issue no read or write before approval."""

    def __init__(
        self, *, jobs: SourceJobs, gate: SlackUserGate, target: MartTarget,
        gold_schema: str, plan: JoinPlan, store: LocalMartStore,
    ) -> None:
        self._jobs, self._gate, self._store = jobs, gate, store
        self._target, self._gold_schema, self._plan = target, gold_schema, plan
        self._approval = Stage2PublicationApproval(read_current=self._current)

    def _snapshot(self) -> _Snapshot:
        target, plan = self._target, self._plan
        relations = (plan.anchor_relation, *(branch.relation for branch in plan.branches))
        inputs = load_publication_snapshot(self._jobs, target.source_id, relations)
        projections = validate_join_plan(inputs.columns, inputs.keys, inputs.edges, plan)
        if any(len(names) > stage2_silver._MAX_GROUPED_COLUMNS for names in projections.values()):
            raise ValueError("silver_projection_invalid")
        receipt = inputs.receipt()
        snapshot_id = inputs.snapshot_id
        enrollment = PublicationEnrollment(
            PublicationSource(target.source_id, inputs.provenance[0].version, plan.anchor_relation, snapshot_id),
            self._gold_schema,
        )
        plan_settings = {'kind': 'preaggregate_join', **asdict(plan), 'orphans': 'reject', 'empty_numeric': 'zero'}
        plan_digest = digest_json(plan_settings)
        settings = {
            'target': asdict(target), 'gold_schema': enrollment.gold_target,
            'snapshot_id': snapshot_id, 'receipt': receipt, 'plan': plan_settings, 'plan_digest': plan_digest,
        }
        binding = PublicationBinding(enrollment, ValidatedPublicationDraft(digest_json(settings), enrollment.source, plan_digest))
        return _Snapshot(plan, target, inputs, projections, canonical_json(settings), binding)

    def _current(self, _context: PublicationContext, draft_id: str) -> PublicationBinding | None:
        try:
            binding = self._snapshot().binding
        except (AttributeError, KeyError, TypeError, ValueError):
            return None
        return binding if binding.draft.draft_id == draft_id else None

    def prepare(self, context: PublicationContext) -> Stage2JoinCard | Outcome:
        if type(context) is not PublicationContext:
            return Outcome(Status.DENIED)

        def prepare_card():
            try:
                snapshot = self._snapshot()
            except (AttributeError, KeyError, TypeError, ValueError):
                return Outcome(Status.INVALID)
            token = self._approval.prepare(context, snapshot.binding)
            if isinstance(token, Outcome):
                return token
            return Stage2JoinCard(
                token, snapshot.target, self._gold_schema, snapshot.inputs.provenance,
                snapshot.inputs.snapshot_id, snapshot.inputs.silver_sha256, snapshot.plan, snapshot.binding.draft.digest,
            )

        actor = context.actor
        try:
            result = self._gate.run(SlackRequest(actor.user_id, actor.channel_id, RequestKind.CREATE), execute=prepare_card)
        except Exception:
            return Outcome(Status.FAILED)
        return Outcome(Status.DENIED) if isinstance(result, Denial) else result

    def _publish(self, context: PublicationContext, binding: PublicationBinding) -> Outcome:
        actor = context.actor
        request = SlackRequest(actor.user_id, actor.channel_id, RequestKind.APPROVAL, actor.user_id)

        def allowed():
            return self._gate.run(request, execute=lambda: True) is True

        if not allowed():
            return Outcome(Status.DENIED)
        try:
            snapshot = self._snapshot()
        except ValueError:
            return Outcome(Status.CHANGED)
        if snapshot.binding != binding:
            return Outcome(Status.CHANGED)
        rows = {}
        for relation, projection in snapshot.projections.items():
            rows[relation] = stage2_silver.read_stage2_silver_grouped(
                snapshot.inputs.sources[relation].artifacts,
                **snapshot.inputs.projection_arguments(relation), columns=projection,
            )
        result = prepare_preaggregate_join(snapshot.inputs.columns, snapshot.inputs.keys, snapshot.inputs.edges,
                                           snapshot.plan, rows)
        artifact = canonical_json([
            {name: format(value, 'f') if isinstance(value, Decimal) else value for name, value in row.items()}
            for row in result
        ]).encode('utf-8')

        def before_commit():
            try:
                latest = self._snapshot()
                if latest.binding != binding or latest.inputs != snapshot.inputs:
                    raise _CommitBlocked(Status.CHANGED)
                latest.inputs.assert_silver_current(latest.plan.anchor_relation)
            except (OSError, ValueError):
                raise _CommitBlocked(Status.CHANGED) from None
            if not allowed():
                raise _CommitBlocked(Status.DENIED)

        warning = self._store.publish(snapshot.target, uuid4().hex, snapshot.settings, artifact, before_commit=before_commit)
        return Outcome(Status.PUBLISHED_WITH_WARNING if warning else Status.PUBLISHED)

    def create(self, token: str, context: PublicationContext, action: Action) -> Outcome:
        try:
            return self._approval.click(token, context, action, publish=self._publish)
        except _CommitBlocked as blocked:
            return Outcome(blocked.status)
        except PublicationUnknown:
            return Outcome(Status.PUBLICATION_UNKNOWN)
        except Exception:
            return Outcome(Status.FAILED)
