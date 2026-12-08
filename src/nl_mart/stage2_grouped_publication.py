"""Publish a reviewed grouped daily plan to one locally enrolled mart."""

import json
from dataclasses import asdict, dataclass
from decimal import Decimal
from hashlib import sha256
from uuid import uuid4

from db_explorer import stage2_silver
from db_explorer.source_first_load import RelationLoad
from db_explorer.source_jobs import SourceJobs
from db_explorer.stage2_source import FirstLoadEvidence, SourceProvenance, Stage2Source, resolve_stage2_source
from generalization.source_v2.stage2_daily_duration import (
    DailyDurationPlan,
    prepare_stage2_daily_duration,
    validate_stage2_duration_plan,
)
from generalization.source_v2.stage2_grouped_ratio import (
    GroupedDailyPlan,
    prepare_stage2_grouped_ratio,
    validate_stage2_grouped_plan,
)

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

type _DailyPlan = GroupedDailyPlan | DailyDurationPlan


@dataclass(frozen=True)
class Stage2GroupedCard:
    token: str
    target: MartTarget
    gold_schema: str
    provenance: SourceProvenance
    silver_sha256: str
    receipt_digest: str
    plan: _DailyPlan
    plan_digest: str


@dataclass(frozen=True)
class _Snapshot:
    source: Stage2Source
    receipt: RelationLoad
    receipt_digest: str
    columns: dict[str, str]
    plan: _DailyPlan
    target: MartTarget
    settings_json: str
    binding: PublicationBinding


class _CommitBlocked(Exception):
    def __init__(self, status: Status) -> None:
        self.status = status


def _json(value: object) -> str:
    return json.dumps(value, sort_keys=True, ensure_ascii=True, separators=(",", ":"), allow_nan=False)


def _digest(value: str) -> str:
    return sha256(value.encode("utf-8")).hexdigest()


class Stage2GroupedPublication:
    """Keep the enrollment, plan and approval tokens in the local publisher."""

    def __init__(
        self, *, jobs: SourceJobs, gate: SlackUserGate, target: MartTarget, relation: str,
        gold_schema: str, plan: _DailyPlan, store: LocalMartStore,
    ) -> None:
        self._jobs, self._gate, self._store = jobs, gate, store
        self._target, self._relation, self._gold_schema, self._plan = target, relation, gold_schema, plan
        self._approval = Stage2PublicationApproval(read_current=self._current_binding)

    def _snapshot(self) -> _Snapshot:
        target, plan = self._target, self._plan
        receipt: tuple[FirstLoadEvidence, str] | None = None

        def read(provenance: SourceProvenance) -> FirstLoadEvidence | None:
            nonlocal receipt
            receipt = self._jobs.read_first_load_receipt(provenance)
            return receipt[0] if receipt is not None else None

        source = resolve_stage2_source(
            self._jobs.store, source_id=target.source_id, relation=self._relation,
            load_root=self._jobs.directory, first_load=read,
        )
        if receipt is None:
            raise ValueError("first_load_receipt_required")
        evidence, silver_sha256 = receipt
        (loaded,) = evidence.result.relations
        p = source.provenance
        enrollment = PublicationEnrollment(
            PublicationSource(p.source_id, p.version, p.relation, silver_sha256), self._gold_schema,
        )
        _, table = p.relation.split(".")
        columns = {name: field["type_name"] for name, field in source.metadata.tables[table]["columns"].items()}
        if isinstance(plan, DailyDurationPlan):
            validate_stage2_duration_plan(columns, plan)
        else:
            validate_stage2_grouped_plan(columns, plan)
        plan_settings = asdict(plan)
        if isinstance(plan, DailyDurationPlan):
            # Bind the operator and its unit while retaining existing ratio plan identities.
            plan_settings["kind"] = "daily_duration"
        plan_digest = _digest(_json(plan_settings))
        receipt_settings = {
            "job_directory": evidence.result.directory.name,
            "silver_sha256": silver_sha256,
            "relation": asdict(loaded),
        }
        receipt_digest = _digest(_json(receipt_settings))
        settings = _json({
            "target": asdict(target),
            "gold_schema": enrollment.gold_target,
            "source": asdict(p),
            "receipt": receipt_settings,
            "plan": plan_settings,
            "plan_digest": plan_digest,
        })
        draft = ValidatedPublicationDraft(_digest(settings), enrollment.source, plan_digest)
        return _Snapshot(
            source, loaded, receipt_digest, columns, plan, target, settings, PublicationBinding(enrollment, draft),
        )

    def _current_binding(self, _context: PublicationContext, draft_id: str) -> PublicationBinding | None:
        try:
            binding = self._snapshot().binding
        except ValueError:
            return None
        return binding if binding.draft.draft_id == draft_id else None

    def prepare(self, context: PublicationContext) -> Stage2GroupedCard | Outcome:
        """Validate registered metadata and issue a card for the authenticated context."""
        if type(context) is not PublicationContext:
            return Outcome(Status.DENIED)

        def prepare_card() -> Stage2GroupedCard | Outcome:
            try:
                current = self._snapshot()
            except ValueError:
                return Outcome(Status.INVALID)
            token = self._approval.prepare(context, current.binding)
            if isinstance(token, Outcome):
                return token
            enrollment = current.binding.enrollment
            return Stage2GroupedCard(
                token, current.target, enrollment.gold_target, current.source.provenance,
                enrollment.source.silver_identity, current.receipt_digest, current.plan, current.binding.draft.digest,
            )

        actor = context.actor
        try:
            result = self._gate.run(
                SlackRequest(actor.user_id, actor.channel_id, RequestKind.CREATE), execute=prepare_card,
            )
        except Exception:
            return Outcome(Status.FAILED)
        return Outcome(Status.DENIED) if isinstance(result, Denial) else result

    def _allowed(self, request: SlackRequest) -> bool:
        return self._gate.run(request, execute=lambda: True) is True

    def _publish(self, context: PublicationContext, binding: PublicationBinding) -> Outcome:
        actor = context.actor
        # The approval token has already matched the original actor and thread.
        request = SlackRequest(actor.user_id, actor.channel_id, RequestKind.APPROVAL, actor.user_id)

        try:
            current = self._snapshot()
        except ValueError:
            return Outcome(Status.CHANGED)
        if current.binding != binding:
            return Outcome(Status.CHANGED)
        if not self._allowed(request):
            return Outcome(Status.DENIED)

        plan = current.plan
        measure_columns = (
            (plan.duration.start_column, plan.duration.end_column)
            if isinstance(plan, DailyDurationPlan)
            else (plan.ended_column, *(ratio.column for ratio in plan.ratios))
        )
        projection = tuple(dict.fromkeys((
            plan.day_column, *plan.group_columns, plan.distinct_column, *measure_columns,
        )))
        expected_digest = binding.enrollment.source.silver_identity
        receipt = current.receipt
        silver_rows = stage2_silver.read_stage2_silver_grouped(
            current.source.artifacts,
            expected_sha256=expected_digest,
            expected_source_count=receipt.source_count,
            expected_bronze_count=receipt.bronze_count,
            expected_silver_count=receipt.silver_count,
            columns=projection,
        )
        schema, table = current.source.provenance.relation.split(".")
        relation = (schema, table)
        registry = {relation: current.columns}
        if isinstance(plan, DailyDurationPlan):
            rows = prepare_stage2_daily_duration(registry, relation, silver_rows, plan=plan)
        else:
            rows = prepare_stage2_grouped_ratio(registry, relation, silver_rows, plan=plan)
        artifact = _json([
            {name: str(value) if isinstance(value, Decimal) else value for name, value in row.items()}
            for row in rows
        ]).encode("utf-8")

        def before_commit() -> None:
            try:
                latest = self._snapshot()
                if latest.binding != binding or latest.source.artifacts != current.source.artifacts:
                    raise _CommitBlocked(Status.CHANGED)
                data = stage2_silver._read_bytes(latest.source.artifacts.silver_database)
                if sha256(data).hexdigest() != expected_digest:
                    raise _CommitBlocked(Status.CHANGED)
            except ValueError:
                raise _CommitBlocked(Status.CHANGED) from None
            if not self._allowed(request):
                raise _CommitBlocked(Status.DENIED)

        warning = self._store.publish(
            current.target, uuid4().hex, current.settings_json, artifact, before_commit=before_commit,
        )
        return Outcome(Status.PUBLISHED_WITH_WARNING if warning else Status.PUBLISHED)

    def create(self, token: str, context: PublicationContext, action: Action) -> Outcome:
        """Consume a context-bound approval and report only publication status."""
        try:
            return self._approval.click(token, context, action, publish=self._publish)
        except _CommitBlocked as blocked:
            return Outcome(blocked.status)
        except PublicationUnknown:
            return Outcome(Status.PUBLICATION_UNKNOWN)
        except Exception:
            return Outcome(Status.FAILED)
