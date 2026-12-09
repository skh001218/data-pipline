"""Metadata-only review and exact-version tool delivery for registered chart queries."""
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
import logging
from pathlib import Path
from time import monotonic

from .confirmation import PendingConfirmations
from .data_pipline_query import Dimension, Measure, PresentationPlan, RegisteredQueryCapability, build_presentation_plan
from .query_presentation import SlackQueryPresentation, build_slack_presentation
from .stage2_query import QueryStatus, ReleaseIdentity, SlackQueryContext

_LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class PublishedQueryCapability:
    capability: RegisteredQueryCapability
    release: ReleaseIdentity
    data_as_of: datetime
    fixed_filters: tuple[tuple[str, str], ...] = ()

    def __post_init__(self) -> None:
        if type(self.capability) is not RegisteredQueryCapability or type(self.release) is not ReleaseIdentity:
            raise ValueError('expected registered capability and exact release')
        if not isinstance(self.data_as_of, datetime) or self.data_as_of.utcoffset() is None:
            raise ValueError('expected an explicit data watermark')

    @classmethod
    def from_catalog(cls, *, metric: str, label: str, timezone: str, structure: Mapping[str, object],
                     dimensions: tuple[Dimension, ...], measures: tuple[Measure, ...],
                     release: ReleaseIdentity, data_as_of: datetime,
                     allowed_filters: Mapping[str, Sequence[str]] | None = None) -> 'PublishedQueryCapability':
        """Intersect registered semantics with the pinned mart's catalog structure, not sample rows."""
        rows = structure.get('columns')
        if structure.get('status') != 'ok' or not isinstance(rows, list) or any(not isinstance(c, Mapping) for c in rows):
            raise ValueError('verified mart structure required')
        columns = {c['name']: c for c in rows}
        if len(columns) != len(rows):
            raise ValueError('duplicate registered columns')
        for descriptor, expected_role in [
            *((d, 'time' if d.kind == 'time' else 'dimension') for d in dimensions),
            *((m, 'measure') for m in measures),
        ]:
            column = columns.get(descriptor.id)
            if column is None or column.get('role') != expected_role or column.get('masked') is not False:
                raise ValueError('capability column unavailable')
        return cls(RegisteredQueryCapability(metric, label, dimensions, measures, timezone, allowed_filters or {}),
                   release, data_as_of)


@dataclass(frozen=True)
class ChartQueryCard:
    token: str
    metrics: tuple[str, ...]
    dimensions: tuple[str, ...]
    period: tuple[str | None, str | None]
    filters: tuple[tuple[str, str], ...]
    chart: str
    data_as_of: datetime


@dataclass(frozen=True)
class _Pending:
    metric: str
    registered: PublishedQueryCapability
    plan: PresentationPlan


class RegisteredChartQuery:
    """Ports are trusted, read-only and independently installed by the Gateway owner."""
    def __init__(self, *,
                 lookup: Callable[[str], PublishedQueryCapability | None],
                 read_committed: Callable[[str], ReleaseIdentity | None],
                 can_read: Callable[[SlackQueryContext, PresentationPlan], bool],
                 read_rows: Callable[[ReleaseIdentity, PresentationPlan], Sequence[Mapping[str, object]]],
                 send: Callable[[SlackQueryContext, SlackQueryPresentation], None],
                 font_path: str | Path) -> None:
        self._lookup, self._read_committed, self._can_read = lookup, read_committed, can_read
        self._read_rows, self._send, self._font_path = read_rows, send, font_path
        self._pending = PendingConfirmations[_Pending](clock=monotonic, ttl=300, max_pending=128)

    def _available(self, metric):
        registered = self._lookup(metric)
        if registered is not None and self._read_committed(metric) == registered.release:
            return registered
        return None

    def prepare(self, context: SlackQueryContext, request: dict, *, user_text: str) -> ChartQueryCard | QueryStatus:
        if type(context) is not SlackQueryContext:
            return QueryStatus.DENIED
        if type(request) is not dict or type(request.get('metric')) is not str:
            return QueryStatus.INVALID
        metric = request['metric']
        try:
            registered = self._available(metric)
            if registered is None:
                return QueryStatus.UNAVAILABLE
            # The Gateway supplies the verified message separately from extracted slots.
            plan = build_presentation_plan({**request, 'text': user_text}, registered.capability)
            if self._can_read(context, plan) is not True:
                return QueryStatus.DENIED
        except ValueError:
            return QueryStatus.INVALID
        except Exception:
            return QueryStatus.FAILED
        token = self._pending.issue(context._token_context, _Pending(metric, registered, plan), replace_context=True)
        labels = {d.id: d.label for d in registered.capability.dimensions}
        return ChartQueryCard(token, tuple(m.label for m in plan.measures), tuple(d.label for d in plan.dimensions),
                              (plan.start, plan.end), (*registered.fixed_filters,
                              *((labels[name], value) for name, value in plan.filters)),
                              plan.chart, registered.data_as_of)

    def click(self, context: SlackQueryContext, token: str) -> QueryStatus:
        if type(context) is not SlackQueryContext:
            return QueryStatus.DENIED
        if type(token) is not str:
            return QueryStatus.UNCONFIRMED
        pending = self._pending.take(token, context._token_context)
        if pending is None:
            return QueryStatus.UNCONFIRMED
        metric, capability, plan = pending.value.metric, pending.value.registered, pending.value.plan
        try:
            if self._available(metric) != capability:
                return QueryStatus.UNAVAILABLE
            if self._can_read(context, plan) is not True:
                return QueryStatus.DENIED
            rows = self._read_rows(capability.release, plan)
            result = build_slack_presentation(
                plan, rows, data_as_of=capability.data_as_of, font_path=self._font_path,
                filter_labels={d.id: d.label for d in capability.capability.dimensions},
                fixed_filters=capability.fixed_filters,
            )
            # No result is routed via a model, and late revocation blocks delivery.
            if self._available(metric) != capability:
                return QueryStatus.UNAVAILABLE
            if self._can_read(context, plan) is not True:
                return QueryStatus.DENIED
            if monotonic() >= pending.expires_at:
                return QueryStatus.UNCONFIRMED
            self._send(context, result)
            _LOG.info('Registered chart delivered.', extra={
                'event': 'registered_chart_delivered', 'metric_id': metric, 'release_version': capability.release.version,
                'release_ref': capability.release.ref, 'release_checksum': capability.release.checksum,
            })
        except Exception:
            return QueryStatus.FAILED
        return QueryStatus.SENT
