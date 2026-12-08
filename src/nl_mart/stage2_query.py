"""Confirm a structured Stage 2 query against an exact registered release."""

import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from enum import StrEnum
from time import monotonic

from .confirmation import PendingConfirmations


_METRIC_ID = re.compile(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]*")
_SHA256 = re.compile(r"[a-f0-9]{64}")

type Rows = Sequence[Mapping[str, object]]


def _exact_text(value: object) -> bool:
    return type(value) is str and value.isprintable() and value == value.strip()


@dataclass(frozen=True)
class QueryIntent:
    """A registered metric ID and inclusive calendar date bounds."""

    metric: str
    start: date
    end: date

    def __post_init__(self) -> None:
        if type(self.metric) is not str or not _METRIC_ID.fullmatch(self.metric):
            raise ValueError("Expected a structured metric ID.")
        if type(self.start) is not date or type(self.end) is not date or self.start > self.end:
            raise ValueError("Expected an ordered range of calendar dates.")


@dataclass(frozen=True)
class SlackQueryContext:
    """Construct from verified Slack metadata at prepare and click ingress."""

    user_id: str
    channel_id: str
    thread_id: str

    def __post_init__(self) -> None:
        if not all(_exact_text(value) for value in (self.user_id, self.channel_id, self.thread_id)):
            raise ValueError("Expected a verified Slack actor, channel and thread.")

    @property
    def _token_context(self) -> tuple[str, str]:
        # The separator is excluded from valid context IDs.
        return f"{self.channel_id}\0{self.thread_id}", self.user_id


@dataclass(frozen=True)
class ReleaseIdentity:
    """Exact version, opaque server-owned ref, and lowercase SHA-256 checksum."""

    version: str | int
    ref: str
    checksum: str

    def __post_init__(self) -> None:
        if not (_exact_text(self.version) or (type(self.version) is int and self.version > 0)):
            raise ValueError("Expected a release version.")
        if not _exact_text(self.ref):
            raise ValueError("Expected a server-owned release ref.")
        if type(self.checksum) is not str or not _SHA256.fullmatch(self.checksum):
            raise ValueError("Expected a lowercase SHA-256 checksum.")


class QueryStatus(StrEnum):
    INVALID = "invalid_query"
    DENIED = "denied"
    UNAVAILABLE = "release_unavailable_or_changed"
    UNCONFIRMED = "unconfirmed_or_expired"
    FAILED = "failed"
    SENT = "sent"


@dataclass(frozen=True)
class QueryConfirmation:
    token: str


@dataclass(frozen=True)
class _PendingQuery:
    intent: QueryIntent
    release: ReleaseIdentity


class Stage2QueryConfirmation:
    """Keep single-use query confirmations in one service process.

    Supply trusted metadata lookups for registration and committed publication,
    with None representing absent state. The access port checks current access
    for the verified Slack context and query scope. The reader must open the
    exact immutable release and raise if it cannot honor that identity. The
    service-owned Slack sender delivers rows to the supplied context's thread
    and raises on delivery failure. Route verified confirm clicks to click().
    """

    def __init__(
        self,
        *,
        read_registered: Callable[[str], ReleaseIdentity | None],
        read_committed: Callable[[str], ReleaseIdentity | None],
        can_read: Callable[[SlackQueryContext, QueryIntent], bool],
        read_rows: Callable[[ReleaseIdentity, date, date], Rows],
        send_rows: Callable[[SlackQueryContext, Rows], None],
        clock: Callable[[], float] = monotonic,
        ttl: float = 300,
        max_pending: int = 128,
    ) -> None:
        self._read_registered = read_registered
        self._read_committed = read_committed
        self._can_read = can_read
        self._read_rows = read_rows
        self._send_rows = send_rows
        self._clock = clock
        self._pending = PendingConfirmations[_PendingQuery](
            clock=clock, ttl=ttl, max_pending=max_pending,
        )

    def _current_release(self, metric: str) -> ReleaseIdentity | None:
        registered = self._read_registered(metric)
        if type(registered) is not ReleaseIdentity:
            return None
        committed = self._read_committed(metric)
        if type(committed) is ReleaseIdentity and registered == committed:
            return registered
        return None

    def prepare(
        self, intent: QueryIntent, context: SlackQueryContext,
    ) -> QueryConfirmation | QueryStatus:
        if type(context) is not SlackQueryContext:
            return QueryStatus.DENIED
        if type(intent) is not QueryIntent:
            return QueryStatus.INVALID
        try:
            if self._can_read(context, intent) is not True:
                return QueryStatus.DENIED
            release = self._current_release(intent.metric)
        except Exception:
            return QueryStatus.FAILED
        if release is None:
            return QueryStatus.UNAVAILABLE
        return QueryConfirmation(self._pending.issue(context._token_context, _PendingQuery(intent, release)))

    def click(self, token: str, context: SlackQueryContext) -> QueryStatus:
        if type(context) is not SlackQueryContext:
            return QueryStatus.DENIED
        if type(token) is not str:
            return QueryStatus.UNCONFIRMED
        pending = self._pending.take(token, context._token_context)
        if pending is None:
            return QueryStatus.UNCONFIRMED
        intent, release = pending.value.intent, pending.value.release
        try:
            if self._current_release(intent.metric) != release:
                return QueryStatus.UNAVAILABLE
            if self._can_read(context, intent) is not True:
                return QueryStatus.DENIED
            if self._clock() >= pending.expires_at:
                return QueryStatus.UNCONFIRMED
            rows = self._read_rows(release, intent.start, intent.end)
            self._send_rows(context, rows)
        except Exception:
            return QueryStatus.FAILED
        return QueryStatus.SENT
