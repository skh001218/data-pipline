"""Port #140's offline confirmation and menu flow onto the common L1 adapter."""

from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from secrets import token_urlsafe
from threading import Lock
from time import monotonic

from .adapters import ApiAdapter, CliAdapter, Environment, run_request
from .offline_adapter import MENU_GUIDANCE, Failure, ScriptedAdapter, Success


class Action(StrEnum):
    CONFIRM = "confirm"
    CHANGE = "change"


@dataclass(frozen=True)
class Confirmation:
    token: str
    answer: str


@dataclass(frozen=True)
class Menu:
    guidance: str = MENU_GUIDANCE


@dataclass(frozen=True)
class Pending[T]:
    context: tuple[str, str]
    expires_at: float
    value: T


class PendingConfirmations[T]:
    """Bounded token store with context-bound, atomic consumption."""

    def __init__(self, *, clock: Callable[[], float], ttl: float, max_pending: int) -> None:
        if not 0 < ttl <= 1800 or not 0 < max_pending <= 512:
            raise ValueError("Invalid confirmation limits.")
        self._clock = clock
        self._ttl = ttl
        self._max_pending = max_pending
        self._pending: dict[str, Pending[T]] = {}
        self._lock = Lock()

    def _prune(self, now: float) -> None:
        self._pending = {
            token: entry for token, entry in self._pending.items() if now < entry.expires_at
        }

    def issue(self, context: tuple[str, str], value: T, *, replace_context: bool = False) -> str:
        token = token_urlsafe(24)
        with self._lock:
            now = self._clock()
            self._prune(now)
            if replace_context:
                # A revised human preview supersedes unconsumed cards in this context only.
                self._pending = {key: entry for key, entry in self._pending.items() if entry.context != context}
            if len(self._pending) >= self._max_pending:
                self._pending.pop(next(iter(self._pending)))
            self._pending[token] = Pending(context, now + self._ttl, value)
        return token

    def take(self, token: str, context: tuple[str, str]) -> Pending[T] | None:
        with self._lock:
            self._prune(self._clock())
            pending = self._pending.get(token) if isinstance(token, str) else None
            if pending is None or pending.context != context:
                return None
            return self._pending.pop(token)


class ConfirmationFlow:
    """Keep the displayed result in memory and consume it once in its issuing context."""

    def __init__(
        self, *, clock: Callable[[], float] = monotonic, ttl: float = 300, max_pending: int = 128
    ) -> None:
        self._pending = PendingConfirmations[Success](clock=clock, ttl=ttl, max_pending=max_pending)

    def prepare(
        self,
        prompt: str,
        adapter: ScriptedAdapter | CliAdapter | ApiAdapter,
        *,
        channel_id: str,
        user_id: str,
        environment: Environment = Environment.LOCAL,
    ) -> Confirmation | Failure:
        result = run_request(prompt, adapter, environment=environment)
        if isinstance(result, Failure):
            return result
        token = self._pending.issue((channel_id, user_id), result)
        return Confirmation(token, result.answer)

    def confirm(
        self, token: str, *, channel_id: str, user_id: str, action: Action
    ) -> Success | Menu:
        pending = self._pending.take(token, (channel_id, user_id))
        if pending is None or action is not Action.CONFIRM:
            return Menu()
        return pending.value
