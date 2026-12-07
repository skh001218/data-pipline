"""Check current Slack permissions at application callback boundaries."""

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum


class Permission(StrEnum):
    QUERY = "query"
    QUERY_CREATE = "query_create"


class RequestKind(StrEnum):
    QUERY = "query"
    CREATE = "create"
    APPROVAL = "approval"


class DenialReason(StrEnum):
    OUTSIDE_CHANNEL = "channel_not_allowed"
    UNREGISTERED = "unregistered"
    SUSPENDED = "suspended"
    NO_PERMISSION = "permission_denied"
    NOT_REQUESTER = "not_requester"
    PERMISSION_UNAVAILABLE = "permission_unavailable"


_REGISTRATION_MESSAGE = "이 기능을 쓸 수 없어요. DB 탐색 화면의 Slack 사용자 탭에 등록을 요청해 주세요"
_DENIAL_MESSAGES = {
    DenialReason.OUTSIDE_CHANNEL: "이 채널에서는 이 기능을 쓸 수 없어요",
    DenialReason.UNREGISTERED: _REGISTRATION_MESSAGE,
    DenialReason.SUSPENDED: _REGISTRATION_MESSAGE,
    DenialReason.NO_PERMISSION: "마트 만들기 권한이 없어요",
    DenialReason.NOT_REQUESTER: "마트 만들기를 요청한 본인만 승인 카드 버튼을 누를 수 있어요",
    DenialReason.PERMISSION_UNAVAILABLE: "지금은 사용 권한을 확인할 수 없어요",
}


@dataclass(frozen=True)
class CurrentPermission:
    permission: Permission
    active: bool


@dataclass(frozen=True)
class SlackRequest:
    """Actor IDs come from trusted Slack context and the owner from stored approval state."""

    user_id: str
    channel_id: str
    kind: RequestKind
    requester_user_id: str | None = None


@dataclass(frozen=True)
class Denial:
    reason: DenialReason

    @property
    def message(self) -> str:
        return _DENIAL_MESSAGES[self.reason]


@dataclass(frozen=True)
class UsageRecord:
    at: datetime
    user_id: str
    channel_id: str
    kind: RequestKind
    result: str
    reason: DenialReason | None


class SlackUserGate:
    """Use a fresh permission read at each guarded boundary."""

    def __init__(
        self,
        *,
        allowed_channels: Iterable[str],
        read_permission: Callable[[str], CurrentPermission | None],
        write_usage: Callable[[UsageRecord], None],
    ) -> None:
        self._allowed_channels = frozenset(allowed_channels)
        self._read_permission = read_permission
        self._write_usage = write_usage

    def _check(self, request: SlackRequest) -> DenialReason | None:
        if request.channel_id not in self._allowed_channels:
            return DenialReason.OUTSIDE_CHANNEL
        try:
            current = self._read_permission(request.user_id)
        except Exception:
            return DenialReason.PERMISSION_UNAVAILABLE
        if current is None:
            return DenialReason.UNREGISTERED
        if current.active is not True:
            return DenialReason.SUSPENDED
        if current.permission is Permission.QUERY:
            if request.kind is not RequestKind.QUERY:
                return DenialReason.NO_PERMISSION
        elif current.permission is not Permission.QUERY_CREATE:
            return DenialReason.PERMISSION_UNAVAILABLE
        if request.kind is RequestKind.APPROVAL and request.requester_user_id != request.user_id:
            return DenialReason.NOT_REQUESTER
        return None

    def _record(self, request: SlackRequest, reason: DenialReason | None) -> None:
        self._write_usage(UsageRecord(
            at=datetime.now(UTC),
            user_id=request.user_id,
            channel_id=request.channel_id,
            kind=request.kind,
            result="processed" if reason is None else "denied",
            reason=reason,
        ))

    def _deny(self, request: SlackRequest, reason: DenialReason) -> Denial:
        self._record(request, reason)
        return Denial(reason)

    def run[T](
        self,
        request: SlackRequest,
        *,
        execute: Callable[[], T],
        prepare: Callable[[], None] | None = None,
        publish: Callable[[T], None] | None = None,
    ) -> T | Denial:
        """Guard synchronous callbacks and record their final permission outcome.

        For separately scheduled work, call the gate again in the worker at the
        point of execution or publication with the same trusted request context.
        """
        if not isinstance(request.kind, RequestKind):
            raise ValueError("Invalid Slack request kind")
        reason = self._check(request)
        if reason is not None:
            return self._deny(request, reason)
        if prepare is not None:
            prepare()
            reason = self._check(request)
            if reason is not None:
                return self._deny(request, reason)
        result = execute()
        if publish is not None:
            reason = self._check(request)
            if reason is not None:
                return self._deny(request, reason)
            publish(result)
        self._record(request, None)
        return result
