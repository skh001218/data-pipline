"""Publish a reviewed preaggregated join from one attested local Silver snapshot."""

import json
from dataclasses import asdict, dataclass
from decimal import Decimal
from hashlib import sha256
from uuid import uuid4

from db_explorer import stage2_silver
from db_explorer.source_first_load import RelationLoad
from db_explorer.source_jobs import SourceJobs
from db_explorer.stage2_source import SourceProvenance, Stage2Source, resolve_stage2_source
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
    sources: dict[str, Stage2Source]
    loads: dict[str, RelationLoad]
    columns: dict[str, dict[str, str]]
    keys: dict[str, str]
    edges: frozenset[tuple[str, str, str, str]]
    projections: dict[str, tuple[str, ...]]
    snapshot_id: str
    silver_sha256: str
    settings: str
    binding: PublicationBinding


class _CommitBlocked(Exception):
    def __init__(self, status: Status):
        self.status = status


def _json(value: object) -> str:
    return json.dumps(value, sort_keys=True, ensure_ascii=True, separators=(',', ':'), allow_nan=False)


def _digest(value: str) -> str:
    return sha256(value.encode('utf-8')).hexdigest()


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
        snapshot = self._jobs.read_first_load_snapshot(target.source_id, relations)
        if snapshot is None:
            raise ValueError("common_snapshot_receipt_required")
        evidences, silver_sha256 = snapshot
        result = evidences[0].result
        version = self._jobs.store.get(target.source_id)
        if version is None or any(
            evidence.provenance.version != version.version or evidence.provenance.config_sha256 != version.config_sha256
            for evidence in evidences
        ):
            raise ValueError("snapshot_registration_changed")
        by_id = {ev.provenance.object_id: ev.provenance.relation for ev in evidences}
        edge_set: set[tuple[str, str, str, str]] = set()
        for row in version.config['relations']:
            child, parent = row['from'], row['to']
            if child['objectId'] in by_id and parent['objectId'] in by_id:
                edge_set.add((by_id[child['objectId']], child['column'], by_id[parent['objectId']], parent['column']))
        edges = frozenset(edge_set)
        loads = {f'{row.schema}.{row.table}': row for row in result.relations}
        sources, columns, keys = {}, {}, {}
        for relation, evidence in zip(relations, evidences, strict=True):
            def first_load(provenance, expected=evidence):
                return expected if provenance == expected.provenance else None

            source = resolve_stage2_source(
                self._jobs.store, source_id=target.source_id, relation=relation,
                load_root=self._jobs.directory, first_load=first_load,
            )
            sources[relation] = source
            table = relation.split('.')[1]
            columns[relation] = {
                name: field['type_name'] for name, field in source.metadata.tables[table]['columns'].items()
            }
            (keys[relation],) = loads[relation].key
        projections = validate_join_plan(columns, keys, edges, plan)
        if any(len(names) > stage2_silver._MAX_GROUPED_COLUMNS for names in projections.values()):
            raise ValueError("silver_projection_invalid")
        receipt = {
            'job_directory': result.directory.name,
            'silver_sha256': silver_sha256,
            'members': [
                {'source': asdict(sources[relation].provenance), 'load': asdict(loads[relation])}
                for relation in sorted(relations)
            ],
        }
        snapshot_id = _digest(_json(receipt))
        enrollment = PublicationEnrollment(
            PublicationSource(target.source_id, version.version, plan.anchor_relation, snapshot_id), self._gold_schema,
        )
        plan_settings = {'kind': 'preaggregate_join', **asdict(plan), 'orphans': 'reject', 'empty_numeric': 'zero'}
        plan_digest = _digest(_json(plan_settings))
        settings = _json({
            'target': asdict(target), 'gold_schema': enrollment.gold_target,
            'snapshot_id': snapshot_id, 'receipt': receipt, 'plan': plan_settings, 'plan_digest': plan_digest,
        })
        binding = PublicationBinding(enrollment, ValidatedPublicationDraft(_digest(settings), enrollment.source, plan_digest))
        return _Snapshot(plan, target, sources, loads, columns, keys, edges, projections,
                         snapshot_id, silver_sha256, settings, binding)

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
                token, snapshot.target, self._gold_schema, tuple(source.provenance for source in snapshot.sources.values()),
                snapshot.snapshot_id, snapshot.silver_sha256, snapshot.plan, snapshot.binding.draft.digest,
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
            loaded = snapshot.loads[relation]
            rows[relation] = stage2_silver.read_stage2_silver_grouped(
                snapshot.sources[relation].artifacts, expected_sha256=snapshot.silver_sha256,
                expected_source_count=loaded.source_count, expected_bronze_count=loaded.bronze_count,
                expected_silver_count=loaded.silver_count, columns=projection,
            )
        result = prepare_preaggregate_join(snapshot.columns, snapshot.keys, snapshot.edges, snapshot.plan, rows)
        artifact = _json([
            {name: format(value, 'f') if isinstance(value, Decimal) else value for name, value in row.items()}
            for row in result
        ]).encode('utf-8')

        def before_commit():
            try:
                latest = self._snapshot()
                if latest.binding != binding or latest.sources != snapshot.sources:
                    raise _CommitBlocked(Status.CHANGED)
                # All three projected relations were read from this exact sealed Silver file.
                silver = latest.sources[latest.plan.anchor_relation].artifacts.silver_database
                if sha256(stage2_silver._read_bytes(silver)).hexdigest() != snapshot.silver_sha256:
                    raise _CommitBlocked(Status.CHANGED)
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
