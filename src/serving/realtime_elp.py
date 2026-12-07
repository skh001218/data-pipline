"""Offline realtime elp adapter for Hermes.

L6 supplies gateway authenticity, an authoritative confirmation verifier that
atomically consumes approvals to prevent replay, and the isolated PNG publisher.
The verifier binds approval to the channel, user, thread, and full selection.
The publisher issues an opaque posting reference independent of the row data.
"""

from collections.abc import Callable, Iterable
import re

from serving.realtime_query import (
    EVENT_TYPES,
    METRICS,
    SOURCE,
    Fetch,
    MenuSelection,
    menu_bounds,
    query_menu,
)

Confirm = Callable[[str, str, str, MenuSelection, object], bool]
Publish = Callable[[str, str, str, dict], str]
_POSTING_REFERENCE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._~:-]{0,255}")


class RealtimeElp:
    """Authorize realtime requests and hand ClickHouse results to the publisher."""

    def __init__(
        self,
        *,
        fetch: Fetch,
        allowed_channels: Iterable[str],
        allowed_users: Iterable[str],
        confirm: Confirm,
        publish: Publish,
    ) -> None:
        self._fetch = fetch
        self._allowed_channels = frozenset(allowed_channels)
        self._allowed_users = frozenset(allowed_users)
        self._confirm = confirm
        self._publish = publish

    def _allowed(self, channel: str, user: str) -> bool:
        return (
            type(channel) is str and bool(channel.strip()) and channel in self._allowed_channels
            and type(user) is str and bool(user.strip()) and user in self._allowed_users
        )

    def metrics_list(self, channel: str, user: str) -> list[dict]:
        """Return catalog definitions for an allowed channel and user."""
        if not self._allowed(channel, user):
            return []
        return [
            {
                "metric": key,
                "name": metric.name,
                "definition": metric.definition,
                "source": SOURCE,
                "unit": metric.unit,
                "window_minutes": metric.window_minutes,
                "dimension": metric.dimension,
                "allowed_dimension_values": EVENT_TYPES if metric.dimension == "event_type" else None,
            }
            for key, metric in METRICS.items()
        ]

    def query(
        self,
        channel: str,
        user: str,
        thread: str,
        selection: MenuSelection,
        confirmation: object = None,
    ) -> dict[str, bool | str]:
        """Return only success and, when posted, the publisher's opaque reference.

        The publisher returns a compact ASCII reference using letters, digits,
        and the separators in _POSTING_REFERENCE. All failures return {"ok": False}.
        """
        if (
            not self._allowed(channel, user)
            or type(thread) is not str or not thread.strip()
            or type(selection) is not MenuSelection
        ):
            return {"ok": False}

        try:
            menu_bounds(selection)
            if not confirmation or self._confirm(channel, user, thread, selection, confirmation) is not True:
                return {"ok": False}

            result = query_menu(selection, fetch=self._fetch, include_final=True)
            if not self._allowed(channel, user):
                return {"ok": False}

            location = self._publish(channel, user, thread, result)
            if type(location) is str and _POSTING_REFERENCE.fullmatch(location):
                return {"ok": True, "location": location}
        except Exception:
            return {"ok": False}

        return {"ok": False}
