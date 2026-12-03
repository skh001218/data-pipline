"""In-process ownership of admitted connections; never cache credentials here."""

from contextlib import contextmanager
from dataclasses import dataclass, field
from threading import Lock
from typing import Protocol


class Closable(Protocol):
    def close(self) -> None: ...


@dataclass(eq=False, slots=True)
class _Entry:
    account: str
    handle: Closable = field(repr=False)
    lock: Lock = field(default_factory=Lock, repr=False)


class Connections:
    """Registry keyed by a session digest and exact registered target ID."""

    def __init__(self):
        self._entries: dict[tuple[bytes, str], _Entry] = {}
        self._lock = Lock()

    def replace(self, session: bytes, account: str, target: str, handle: Closable) -> None:
        with self._lock:
            previous = self._entries.get((session, target))
            self._entries[(session, target)] = _Entry(account, handle)
        if previous is not None:
            self._close(previous)

    @contextmanager
    def borrow(self, session: bytes, target: str):
        # Never share a live connection with concurrent requests or another session.
        with self._lock:
            entry = self._entries.get((session, target))
            if entry is not None and not entry.lock.acquire(blocking=False):
                entry = None
        if entry is None:
            yield None
            return
        try:
            yield entry.handle
        finally:
            entry.lock.release()

    @staticmethod
    def _close(entry):
        # A request already holding the handle completes under its bounded DB timeout.
        with entry.lock:
            try:
                entry.handle.close()
            except Exception:
                # Driver exceptions may embed connection information.
                pass

    def _remove(self, matches):
        with self._lock:
            removed = []
            for key, entry in tuple(self._entries.items()):
                if matches(key, entry):
                    removed.append(self._entries.pop(key))
        for entry in removed:
            self._close(entry)

    def revoke_session(self, session: bytes) -> None:
        self._remove(lambda key, entry: key[0] == session)

    def revoke_account(self, account: str) -> None:
        self._remove(lambda key, entry: entry.account == account)

    def expire(self, session_is_active) -> None:
        # Snapshot keys: do not query the user store while holding the registry lock.
        with self._lock:
            sessions = {session for session, _ in self._entries}
        stale = {session for session in sessions if not session_is_active(session)}
        self._remove(lambda key, entry: key[0] in stale)

    def close(self) -> None:
        self._remove(lambda key, entry: True)
