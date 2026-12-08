"""Bind a reviewed Stage 2 publication to current server state at callback entry."""

import re
from collections.abc import Callable
from dataclasses import dataclass
from time import monotonic

from .approval import Action, Actor, Outcome, Status
from .confirmation import PendingConfirmations


_IDENTIFIER = r"[a-z_][a-z0-9_]{0,62}"
_RELATION = re.compile(rf"{_IDENTIFIER}\.{_IDENTIFIER}")
_SHA256 = re.compile(r"[a-f0-9]{64}")
_GOLD_PREFIX = "gold_"
_PG_IDENTIFIER_BYTES = 63


def _exact_text(value: object) -> bool:
    return type(value) is str and bool(value) and value.isprintable() and value == value.strip()


@dataclass(frozen=True)
class PublicationSource:
    """Project the trusted source handoff's ID, version and qualified relation.

    The caller supplies a silver identity that changes when the attested silver
    artifact is replaced, including replacement at the same path or table name.
    """

    source_id: str
    version: int
    relation: str
    silver_identity: str

    def __post_init__(self) -> None:
        if not _exact_text(self.source_id) or any(
            not (char.isalnum() or char in "_-") for char in self.source_id
        ):
            raise ValueError("Invalid publication source ID.")
        if type(self.version) is not int or self.version < 1:
            raise ValueError("Publication requires a positive registered version.")
        if type(self.relation) is not str or not _RELATION.fullmatch(self.relation):
            raise ValueError("Publication requires one qualified relation.")
        if not _exact_text(self.silver_identity):
            raise ValueError("Publication requires a silver identity.")


@dataclass(frozen=True)
class PublicationEnrollment:
    """Trusted enrollment of one schema name to use as a single quoted identifier."""

    source: PublicationSource
    gold_target: str

    def __post_init__(self) -> None:
        if type(self.source) is not PublicationSource:
            raise ValueError("Publication requires a registered source.")
        expected = _GOLD_PREFIX + self.source.source_id
        if (
            type(self.gold_target) is not str
            or self.gold_target != expected
            or len(expected.encode("utf-8")) > _PG_IDENTIFIER_BYTES
        ):
            raise ValueError("Publication requires one exact gold schema within the identifier byte limit.")


@dataclass(frozen=True)
class ValidatedPublicationDraft:
    """Evidence from server validation of the reviewed draft against this source."""

    draft_id: str
    source: PublicationSource
    digest: str

    def __post_init__(self) -> None:
        if not _exact_text(self.draft_id) or type(self.source) is not PublicationSource:
            raise ValueError("Publication requires a draft validated for a registered source.")
        if type(self.digest) is not str or not _SHA256.fullmatch(self.digest):
            raise ValueError("Publication requires a validated draft SHA-256 digest.")


@dataclass(frozen=True)
class PublicationBinding:
    enrollment: PublicationEnrollment
    draft: ValidatedPublicationDraft

    def __post_init__(self) -> None:
        if (
            type(self.enrollment) is not PublicationEnrollment
            or type(self.draft) is not ValidatedPublicationDraft
            or self.enrollment.source != self.draft.source
        ):
            raise ValueError("Validated draft and target enrollment must bind the same source.")


@dataclass(frozen=True)
class PublicationContext:
    """Actor and conversation identifiers from authenticated request metadata."""

    actor: Actor
    thread_id: str

    def __post_init__(self) -> None:
        if type(self.actor) is not Actor or not all(
            _exact_text(value) for value in (*self.actor.context, self.thread_id)
        ):
            raise ValueError("Publication requires an actor, channel and thread.")

    @property
    def _token_context(self) -> tuple[str, str]:
        # The separator is excluded from all context IDs by _exact_text.
        return f"{self.actor.channel_id}\0{self.thread_id}", self.actor.user_id


class Stage2PublicationApproval:
    """Issue and consume approval tokens inside one server process.

    The lead supplies read_current using the existing authorization gates. It
    resolves the server-owned selection for the context and draft ID, reads
    current registered source and silver evidence, and joins a trusted target
    enrollment with a digest computed from the server-validated draft. Load the
    enrollment from server configuration independently of draft or model
    fields. Return None for denied, missing or superseded state. The lookup
    must return a coherent snapshot.

    Prepare with the exact binding shown for review. At approval time ingress
    supplies the token, authenticated context and Action. The synchronous
    callback receives the freshly checked binding and must use its exact
    identifiers and digest. The caller owns consistency beyond callback entry.
    """

    def __init__(
        self,
        *,
        read_current: Callable[[PublicationContext, str], PublicationBinding | None],
        ttl: float = 300,
        max_pending: int = 128,
        clock: Callable[[], float] = monotonic,
    ) -> None:
        self._read_current = read_current
        self._clock = clock
        self._pending = PendingConfirmations[PublicationBinding](
            clock=clock, ttl=ttl, max_pending=max_pending,
        )

    def _check_current(
        self, context: PublicationContext, expected: PublicationBinding,
    ) -> PublicationBinding | Outcome:
        try:
            current = self._read_current(context, expected.draft.draft_id)
        except Exception:
            return Outcome(Status.FAILED)
        if type(current) is not PublicationBinding or current != expected:
            return Outcome(Status.CHANGED)
        return current

    def prepare(self, context: PublicationContext, reviewed: PublicationBinding) -> str | Outcome:
        if type(context) is not PublicationContext:
            return Outcome(Status.DENIED)
        if type(reviewed) is not PublicationBinding:
            return Outcome(Status.INVALID)
        current = self._check_current(context, reviewed)
        if isinstance(current, Outcome):
            return current
        return self._pending.issue(context._token_context, current)

    def click[T](
        self,
        token: str,
        context: PublicationContext,
        action: Action,
        *,
        publish: Callable[[PublicationContext, PublicationBinding], T],
    ) -> T | Outcome:
        """Consume an approval once, including when the publication callback raises."""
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

        current = self._check_current(context, pending.value)
        if isinstance(current, Outcome):
            return current
        if self._clock() >= pending.expires_at:
            return Outcome(Status.UNAPPROVED)
        return publish(context, current)
