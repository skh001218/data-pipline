"""Assemble the one-source Stage 2 service behind verified Slack ingress.

The gateway supplies verified event metadata and a sender. Database connection
factories are confined to the collection and publication services. No tool
response for the model should contain a card, token, approval, or result rows.

The Gateway must render create-card text and fields exclusively from
Stage2CreateCard.public_payload(). Pass the token separately as the opaque
approval action value. The full card stays in the trusted application.
"""

import json
import logging
from collections import defaultdict
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from threading import Lock
from uuid import uuid4

from db_explorer import stage2_silver
from db_explorer.source_jobs import SourceJobs
from db_explorer.stage2_silver import read_stage2_silver
from db_explorer.stage2_source import FirstLoadEvidence, Stage2Source, resolve_stage2_source
from generalization.source_v2 import stage2_daily_aggregate as daily
from generalization.source_v2.stage2_daily_aggregate import prepare_stage2_daily_aggregate

from .adapters import CliAdapter
from .approval import Action, Outcome, Status
from .data_pipline_design import DataPipelineDesign, DesignContext, DesignTurn
from .local_publication import MartTarget
from .offline_adapter import DraftError, Failure, ScriptedAdapter
from .planning import ApprovalCardInput
from .slack_user_gate import RequestKind, SlackRequest, SlackUserGate
from .source_scope import connected_snapshot
from .stage2_design import Stage2ApprovedPlan, Stage2Design
from .stage2_dynamic_gold import Stage2DynamicGoldStore
from .stage2_filming_gold import Stage2FilmingGoldStore
from .stage2_gold_store import PublicationVersion, Stage2GoldStore
from .stage2_publication_binding import (
    PublicationBinding, PublicationContext, PublicationEnrollment, PublicationSource,
    Stage2PublicationApproval, ValidatedPublicationDraft,
)
from .stage2_query import (
    QueryConfirmation, QueryIntent, QueryStatus, ReleaseIdentity, Rows, SlackQueryContext,
    Stage2QueryConfirmation,
)
from .data_pipline_query import Dimension, Measure, PresentationPlan, RegisteredQueryCapability
from .query_presentation import SlackQueryPresentation
from .registered_chart_query import ChartQueryCard, PublishedQueryCapability, RegisteredChartQuery
from .stage2_query_planning import plan_stage2_chart_query, plan_stage2_query
from generalization.source_v2.stage2_category_sum import prepare_stage2_category_sum


_LOGGER = logging.getLogger(__name__)

type GoldStore = Stage2FilmingGoldStore | Stage2DynamicGoldStore | Stage2GoldStore


@dataclass(frozen=True)
class Stage2CreateCard:
    """Server-owned create confirmation and its Slack display fields."""

    token: str
    source_id: str
    source_version: int
    relation: str
    gold_schema: str
    mart_name: str
    date_column: str
    measure_column: str | None
    interpretation: str
    synthetic_examples: tuple[str, ...]
    timezone: str | None = None
    filter_column: str | None = None
    filter_value: str | None = None
    filter_choices: tuple[str, ...] = ()
    measures: tuple[daily.Stage2Measure, ...] = ()
    category_column: str | None = None

    def public_payload(self) -> dict[str, object]:
        """Return the bound plan fields the Gateway can render for human review."""
        fields: dict[str, object] = {
            'relation': self.relation,
            'mart_name': self.mart_name,
            'date_column': self.date_column,
            'measure_column': self.measure_column,
            'timezone': self.timezone,
            'filter_column': self.filter_column,
            'filter_value': self.filter_value,
            'filter_choices': self.filter_choices,
            'measures': tuple(
                {'name': measure.name, 'operation': measure.operation, 'column': measure.column}
                for measure in self.measures
            ),
        }
        if self.category_column is not None:
            fields['category_column'] = self.category_column
        return fields


@dataclass(frozen=True)
class Stage2QueryCard:
    token: str
    metric: str
    start: date
    end: date
    timezone: str | None = None


@dataclass(frozen=True)
class _Input:
    source: Stage2Source
    evidence: FirstLoadEvidence
    enrollment: PublicationEnrollment


@dataclass(frozen=True)
class _Review:
    turn: DesignTurn
    plan: Stage2ApprovedPlan
    binding: PublicationBinding


def _release(version: PublicationVersion | None) -> ReleaseIdentity | None:
    return ReleaseIdentity(version.version, version.ref, version.checksum) if version is not None else None


class Stage2Service:
    """Wire one administratively enrolled destination; create one instance per source.

    The runtime owns the enrollment parameters and checks Slack workspace/channel
    before creating a context. Neither the model nor message text supplies those
    parameters. Schema and registry provisioning belong to the release owner.
    Dynamic stores create the physical mart only behind the approval callback.
    """

    def __init__(
        self, *, jobs: SourceJobs, gate: SlackUserGate, target: MartTarget,
        metric_id: str, relation: str, date_column: str, measure_column: str | None = None,
        gold_schema: str, open_gold: Callable[[PublicationEnrollment], GoldStore],
        model: ScriptedAdapter | CliAdapter, send_rows: Callable[[SlackQueryContext, Rows], None],
        explorer_url: str = '', metric_label: str | None = None,
        timezone: str | None = None, filter_column: str | None = None, filter_value: str | None = None,
        measures: tuple[daily.Stage2Measure, ...] = (),
        category_column: str | None = None, category_label: str | None = None, measure_unit: str = '단위',
        chart_font: str | Path | None = None,
        send_presentation: Callable[[SlackQueryContext, SlackQueryPresentation], None] | None = None,
    ) -> None:
        self._jobs, self._gate, self._target = jobs, gate, target
        self._metric_id, self._metric_label = metric_id, metric_label or metric_id
        self._relation, self._date_column, self._measure_column = relation, date_column, measure_column
        if type(measures) is not tuple or bool(measures) == (measure_column is not None):
            raise ValueError('configure_sum_or_count_measures')
        self._measures = measures
        self._category_column = category_column
        if category_column is None and (category_label is not None or chart_font is not None or send_presentation is not None):
            raise ValueError('category_chart_scope_required')
        if category_column is not None and (measures or chart_font is None or send_presentation is None):
            raise ValueError('category_chart_sum_and_delivery_required')
        if (filter_column is None) != (filter_value is None):
            raise ValueError('filter_column_and_default_value_required')
        self._timezone, self._filter_column, self._filter_value = timezone, filter_column, filter_value
        self._gold_schema, self._open_gold, self._model = gold_schema, open_gold, model
        self._send_rows = send_rows
        self._model_replay = isinstance(model, ScriptedAdapter)
        if self._model_replay:
            _LOGGER.info('Stage 2 replay adapter configured.', extra={
                'event': 'stage2_model_adapter_configured',
                'model_adapter': 'scripted',
                'model_replay': True,
            })
        self._reviews: dict[PublicationContext, _Review] = {}
        self._lock = Lock()
        self._design = DataPipelineDesign(
            gate=gate, snapshot=lambda source_id: connected_snapshot(jobs.store, source_id),
            load_scope=self._planning_scope, explorer_url=explorer_url, adapter=model,
        )
        self._approval = Stage2PublicationApproval(read_current=self._current_binding)
        self._query = Stage2QueryConfirmation(
            read_registered=self._registered, read_committed=self._committed,
            can_read=self._can_query, read_rows=self._read_rows, send_rows=self._report,
        )
        self._chart_capability = None
        self._chart_query = None
        if category_column is not None and send_presentation is not None and chart_font is not None:
            self._chart_capability = RegisteredQueryCapability(
                self._metric_id, self._metric_label,
                (Dimension('day', '일자', 'time'), Dimension(category_column, category_label or category_column, 'category')),
                (Measure('total', self._metric_label, measure_unit, True),), timezone or 'UTC',
            )
            self._chart_query = RegisteredChartQuery(
                lookup=self._chart_registration, read_committed=self._committed,
                can_read=lambda ctx, plan: plan.metric == self._metric_id and self._query_access(ctx),
                read_rows=self._read_chart_rows, send=send_presentation, font_path=chart_font,
            )

    def _input(self) -> _Input:
        receipt: tuple[FirstLoadEvidence, str] | None = None

        def read(provenance):
            nonlocal receipt
            receipt = self._jobs.read_first_load_receipt(provenance)
            return receipt[0] if receipt is not None else None

        source = resolve_stage2_source(
            self._jobs.store, source_id=self._target.source_id, relation=self._relation,
            load_root=self._jobs.directory, first_load=read,
        )
        if receipt is None:
            raise ValueError('first_load_receipt_required')
        p = source.provenance
        return _Input(source, receipt[0], PublicationEnrollment(
            PublicationSource(p.source_id, p.version, p.relation, receipt[1]), self._gold_schema,
        ))

    def _designer(self, current: _Input, filter_value: str | None = None) -> Stage2Design:
        return Stage2Design(
            current.source, date_column=self._date_column, measure_column=self._measure_column,
            mart_name=self._target.name, timezone=self._timezone, filter_column=self._filter_column,
            filter_value=self._filter_value if filter_value is None else filter_value,
            measures=self._measures, category_column=self._category_column,
        )

    def _planning_scope(self, connected):
        try:
            return self._designer(self._input()).load_scope(connected)
        except ValueError:
            return None

    def _design_context(self, context: PublicationContext) -> DesignContext:
        return DesignContext(context.actor.user_id, context.actor.channel_id,
                             self._target.source_id, (self._relation,), thread_id=context.thread_id)

    def _remember_review(self, turn: DesignTurn, context: PublicationContext) -> DesignTurn:
        if isinstance(turn.detail, ApprovalCardInput):
            try:
                current = self._input()
                if turn.source_version != current.source.provenance.version:
                    return DesignTurn(Failure(DraftError.DATA_UNAVAILABLE))
                plan = self._designer(current).approved_plan(turn.detail)
                draft = ValidatedPublicationDraft(uuid4().hex, current.enrollment.source, plan.draft_digest)
                with self._lock:
                    if len(self._reviews) >= 128:
                        self._reviews.pop(next(iter(self._reviews)))
                    self._reviews[context] = _Review(turn, plan, PublicationBinding(current.enrollment, draft))
            except ValueError:
                return DesignTurn(Failure(DraftError.INVALID_CONFIGURATION))
        return turn

    def start_design(self, text: str, context: PublicationContext) -> DesignTurn:
        with self._lock:
            self._reviews.pop(context, None)
        return self._remember_review(self._design.start(text, context=self._design_context(context)), context)

    def follow_design(self, continuation: str, answer: str | Mapping[str, str], context: PublicationContext) -> DesignTurn:
        turn = self._design.follow_up(continuation, answer, context=self._design_context(context))
        return self._remember_review(turn, context)

    def _review(self, context: PublicationContext) -> _Review | None:
        with self._lock:
            return self._reviews.get(context)

    def _allowed_to_create(self, context: PublicationContext) -> bool:
        a = context.actor
        return self._gate.run(SlackRequest(a.user_id, a.channel_id, RequestKind.APPROVAL, a.user_id),
                              execute=lambda: True) is True

    def _current_binding(self, context: PublicationContext, draft_id: str) -> PublicationBinding | None:
        review = self._review(context)
        if review is None or review.binding.draft.draft_id != draft_id or not self._allowed_to_create(context):
            return None
        try:
            current = self._input()
        except ValueError:
            return None
        return review.binding if (current.enrollment == review.binding.enrollment
                                  and current.source.provenance == review.plan.provenance) else None

    def prepare_create(
        self, turn: DesignTurn, context: PublicationContext, *, selected_filter_value: str | None = None,
    ) -> Stage2CreateCard | Outcome:
        """Issue a new card for a trusted human selection (never a model tool argument)."""
        review = self._review(context)
        if review is None or review.turn is not turn or not isinstance(turn.detail, ApprovalCardInput):
            return Outcome(Status.INVALID)
        if self._category_column is not None and selected_filter_value not in (None, self._filter_value):
            # This capability describes the enrolled fixed filter; changing it needs a new enrollment.
            return Outcome(Status.INVALID)
        choices: tuple[str, ...] = ()
        if self._filter_column is None:
            if selected_filter_value is not None:
                return Outcome(Status.INVALID)
        else:
            if self._current_binding(context, review.binding.draft.draft_id) != review.binding:
                return Outcome(Status.CHANGED)
            try:
                current = self._input()
                if current.enrollment != review.binding.enrollment or current.source.provenance != review.plan.provenance:
                    return Outcome(Status.CHANGED)
                # Give only categorical choices to the human; this lookup
                # returns no measure data and no choices reach the model.
                choices = stage2_silver.read_stage2_filter_choices(
                    current.source.artifacts, filter_column=self._filter_column, **_counts(current),
                )
                selected = review.plan.filter_value if selected_filter_value is None else selected_filter_value
                if type(selected) is not str or selected not in choices:
                    return Outcome(Status.INVALID)
                if selected != review.plan.filter_value:
                    plan = self._designer(current, selected).approved_plan(turn.detail)
                    draft = ValidatedPublicationDraft(uuid4().hex, current.enrollment.source, plan.draft_digest)
                    with self._lock:
                        if self._reviews.get(context) is not review:
                            return Outcome(Status.CHANGED)
                        review = _Review(turn, plan, PublicationBinding(current.enrollment, draft))
                        self._reviews[context] = review
            except ValueError:
                return Outcome(Status.INVALID)
        if self._category_column is not None:
            choices = ()
        token = self._approval.prepare(context, review.binding)
        if isinstance(token, Outcome):
            return token
        plan = review.plan
        self._audit_publication('stage2_create_card_prepared', review.binding)
        return Stage2CreateCard(token, plan.provenance.source_id, plan.provenance.version,
                               plan.provenance.relation, review.binding.enrollment.gold_target, plan.mart_name,
                               plan.date_column, plan.measure_column,
                               turn.detail.interpretation, turn.detail.example_rows,
                               plan.timezone, plan.filter_column, plan.filter_value, choices, plan.measures,
                               plan.category_column)

    def _audit_publication(
        self, event: str, binding: PublicationBinding, release: PublicationVersion | None = None,
    ) -> None:
        source = binding.enrollment.source
        extra = {
            'event': event,
            'source_id': source.source_id,
            'source_version': source.version,
            'gold_schema': binding.enrollment.gold_target,
            'mart_name': self._target.name,
            'metric_id': self._metric_id,
            'draft_id': binding.draft.draft_id,
            'draft_digest': binding.draft.digest,
            'model_replay': self._model_replay,
        }
        if release is not None:
            extra.update(release_version=release.version, release_ref=release.ref, release_checksum=release.checksum)
        _LOGGER.info('Stage 2 publication audit.', extra=extra)

    def _category_policy(self) -> str:
        # Do not present an old publication under a different server-side measure or filter.
        fields = (self._date_column, self._category_column, self._measure_column,
                  self._timezone, self._filter_column, self._filter_value)
        return sha256(json.dumps(fields, separators=(',', ':')).encode()).hexdigest()

    def _publish(self, context: PublicationContext, binding: PublicationBinding) -> Outcome:
        try:
            review = self._review(context)
            if review is None or review.binding != binding:
                return Outcome(Status.CHANGED)
            current = self._input()
            if (current.enrollment != binding.enrollment or current.source.provenance != review.plan.provenance
                    or not self._allowed_to_create(context)):
                return Outcome(Status.CHANGED)
            plan = review.plan
            if plan.mart_name != self._target.name:
                return Outcome(Status.CHANGED)
            schema, table = plan.provenance.relation.split('.')
            types = {name: field['type_name'] for name, field in current.source.metadata.tables[table]['columns'].items()}
            store = self._open_gold(binding.enrollment)
            if isinstance(store, (Stage2DynamicGoldStore, Stage2FilmingGoldStore)):
                # DDL shape must agree with the approved plan, not merely the installer port.
                store.assert_approved_shape(
                    self._target, category_column=plan.category_column,
                    measure_names=tuple(measure.name for measure in plan.measures),
                )
            extra = {}
            if plan.category_column is None:
                published_rows = _prepare_rows(current, plan, (schema, table), types)
            else:
                assert plan.measure_column is not None
                projection = tuple(dict.fromkeys(column for column in (
                    plan.date_column, plan.category_column, plan.measure_column, plan.filter_column,
                ) if column is not None))
                raw_rows = stage2_silver.read_stage2_silver_grouped(
                    current.source.artifacts, columns=projection, **_counts(current),
                )
                published_rows, as_of = prepare_stage2_category_sum(
                    types, raw_rows, date_column=plan.date_column, category_column=plan.category_column,
                    measure_column=plan.measure_column, timezone=plan.timezone,
                    filter_column=plan.filter_column, filter_value=plan.filter_value,
                )
                extra['data_as_of'] = as_of
                extra['category_policy_sha256'] = self._category_policy()
            version = store.publish_and_register(
                self._target, published_rows, idempotency_key=binding.draft.draft_id,
                before_commit=lambda: self._current_binding(context, binding.draft.draft_id) == binding,
                **extra,
            )
            self._audit_publication('stage2_publication_release_recorded', binding, version)
            # A successful SQL call is not proof that the registered head can be served.
            if store.read_committed(self._target) != version or store.read_registered(self._metric_id) != version:
                return Outcome(Status.PUBLICATION_UNKNOWN)
            return Outcome(Status.PUBLISHED)
        except Exception:
            # Never surface source values, database locations or connection details.
            return Outcome(Status.FAILED)

    def create(self, token: str, context: PublicationContext, action: Action) -> Outcome:
        return self._approval.click(token, context, action, publish=self._publish)

    def _can_query(self, context: SlackQueryContext, intent: QueryIntent) -> bool:
        return (intent.metric == self._metric_id and self._query_access(context))

    def _query_access(self, context: SlackQueryContext) -> bool:
        return self._gate.run(SlackRequest(context.user_id, context.channel_id, RequestKind.QUERY),
                              execute=lambda: True) is True

    def _gold(self) -> GoldStore:
        return self._open_gold(self._input().enrollment)

    def _registered(self, metric: str) -> ReleaseIdentity | None:
        return _release(self._gold().read_registered(metric)) if metric == self._metric_id else None

    def _committed(self, metric: str) -> ReleaseIdentity | None:
        return _release(self._gold().read_committed(self._target)) if metric == self._metric_id else None

    def _read_rows(self, release: ReleaseIdentity, start: date, end: date) -> Rows:
        rows = self._gold().read_rows(PublicationVersion(release.version, release.ref, release.checksum), start, end)
        _LOGGER.info('Stage 2 query release read.', extra={
            'event': 'stage2_query_release_read',
            'metric_id': self._metric_id,
            'source_id': self._target.source_id,
            'release_version': release.version,
            'release_ref': release.ref,
            'release_checksum': release.checksum,
            'model_replay': self._model_replay,
        })
        return rows

    def _report(self, context: SlackQueryContext, rows: Rows) -> None:
        if not self._query_access(context):
            raise PermissionError('query_access_changed')
        self._send_rows(context, rows)

    def prepare_query(self, intent: QueryIntent, context: SlackQueryContext) -> QueryConfirmation | QueryStatus:
        if self._chart_query is not None:
            return QueryStatus.INVALID
        return self._query.prepare(intent, context)

    def _chart_registration(self, metric: str) -> PublishedQueryCapability | None:
        capability = self._chart_capability
        if capability is None or metric != self._metric_id:
            return None
        store = self._gold()
        version = store.read_registered(metric)
        if version is None:
            return None
        release = _release(version)
        assert release is not None
        # Only the immutable publication watermark is read before [보기].
        filters = ((self._filter_column, self._filter_value),) if (
            self._filter_column is not None and self._filter_value is not None
        ) else ()
        return PublishedQueryCapability(
            capability, release, store.read_data_as_of(version, category_policy_sha256=self._category_policy()), filters,
        )

    def _read_chart_rows(self, release: ReleaseIdentity, plan: PresentationPlan):
        start = date.fromisoformat(plan.start) if plan.start else date.min
        end = date.fromisoformat(plan.end) if plan.end else date.max
        column = self._category_column
        if column is None or type(release.version) is not int:
            raise ValueError('category_publication_required')
        rows = self._gold().read_category_rows(
            PublicationVersion(release.version, release.ref, release.checksum), start, end,
            category_policy_sha256=self._category_policy(),
        )
        axes = tuple(d.id for d in plan.dimensions)
        totals: dict[tuple[str, ...], Decimal] = defaultdict(Decimal)
        for row in rows:
            day, category, total = row['day'], row['category'], row['total']
            if type(day) is not date or type(category) is not str or type(total) is not Decimal:
                raise ValueError('invalid_category_publication_row')
            physical = {'day': day.isoformat(), column: category}
            key = tuple(physical[axis] for axis in axes)
            totals[key] = daily._add_decimal(totals[key], total)
        return [{**dict(zip(axes, key, strict=True)), 'total': value} for key, value in sorted(totals.items())]

    def start_query(self, text: str, context: SlackQueryContext) -> Stage2QueryCard | ChartQueryCard | QueryStatus:
        try:
            if not self._query_access(context):
                return QueryStatus.DENIED
            registered = self._registered(self._metric_id)
            if registered is None or registered != self._committed(self._metric_id):
                return QueryStatus.UNAVAILABLE
            if self._chart_query is not None and self._chart_capability is not None:
                slots = plan_stage2_chart_query(text, self._model, capability=self._chart_capability)
                if isinstance(slots, Failure):
                    return QueryStatus.INVALID
                return self._chart_query.prepare(context, slots, user_text=text)
            plan = plan_stage2_query(text, self._model, metric_id=self._metric_id, metric_label=self._metric_label)
        except Exception:
            return QueryStatus.FAILED
        if isinstance(plan, Failure):
            return QueryStatus.INVALID
        pending = self.prepare_query(plan, context)
        if isinstance(pending, QueryStatus):
            return pending
        return Stage2QueryCard(pending.token, plan.metric, plan.start, plan.end, self._timezone)

    def view(self, token: str, context: SlackQueryContext) -> QueryStatus:
        if self._chart_query is not None:
            return self._chart_query.click(context, token)
        return self._query.click(token, context)


def _counts(current: _Input) -> dict:
    (relation,) = current.evidence.result.relations
    return dict(expected_sha256=current.enrollment.source.silver_identity,
                expected_source_count=relation.source_count, expected_bronze_count=relation.bronze_count,
                expected_silver_count=relation.silver_count)


def _prepare_rows(current: _Input, plan: Stage2ApprovedPlan, relation: tuple[str, str], types: dict[str, str]):
    # This function is called only from the approved publication callback.
    if plan.measures:
        columns = tuple(dict.fromkeys(m.column for m in plan.measures if m.column is not None))
        rows = stage2_silver.read_stage2_silver_counts(
            current.source.artifacts, day_column=plan.date_column, distinct_columns=columns,
            filter_column=plan.filter_column, date_is_timestamptz=plan.timezone is not None, **_counts(current),
        )
        return daily.prepare_stage2_daily_counts(
            {relation: types}, relation, rows, date_column=plan.date_column, measures=plan.measures,
            timezone=plan.timezone, filter_column=plan.filter_column, filter_value=plan.filter_value,
        )
    if plan.measure_column is None:
        raise ValueError('sum_measure_column_required')
    projection = {} if plan.filter_column is None else {'filter_column': plan.filter_column}
    day_type = {} if plan.timezone is None else {'date_is_timestamptz': True}
    rows = read_stage2_silver(
        current.source.artifacts, day_column=plan.date_column, amount_column=plan.measure_column,
        **_counts(current), **projection, **day_type,
    )
    return prepare_stage2_daily_aggregate(
        {relation: types}, relation, rows, date_column=plan.date_column, measure_column=plan.measure_column,
        timezone=plan.timezone, filter_column=plan.filter_column, filter_value=plan.filter_value,
    ).rows
