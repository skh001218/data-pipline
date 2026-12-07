"""Offline Slack reply harness for the Hermes realtime query flow."""

from collections.abc import Callable, Iterable
from dataclasses import dataclass, replace
from datetime import datetime
from secrets import token_urlsafe
from threading import Lock
from time import monotonic

from serving.realtime_elp import RealtimeElp
from serving.realtime_query import METRICS, Fetch, MenuSelection, menu_bounds, validate_dimension_value

_CONFIRM = "rt_confirm"
_CONFIRM_TTL_SECONDS = 300
_MAX_PENDING = 1_000
_PREVIEW_ROWS = 10
_OFFLINE_THREAD = "offline"
_RETRY = "지표 이름과 조회 기간을 포함해 자연어로 다시 요청해 주세요."
_STALE_CONFIRMATION = f"확인 요청이 만료되었거나 이미 사용되었거나 유효하지 않습니다. {_RETRY}"

Resolver = Callable[[str], MenuSelection | None]


@dataclass(frozen=True)
class SlackReply:
    message: dict
    data: dict | None = None


@dataclass(frozen=True)
class _Pending:
    channel: str
    user: str
    selection: MenuSelection
    expires_at: float


def _plain(text: str) -> dict:
    return {"type": "plain_text", "text": text}


def _section(text: str) -> dict:
    return {"type": "section", "text": _plain(text)}


def _filter_label(value: str | None) -> str:
    if value is None:
        return "전체"
    return "미분류" if value == "" else value


def _row_summary(result: dict, unit: str) -> str:
    if "products" in result:
        return " · ".join(
            f"상품 {product['product_id']} {product['purchase_count']}건"
            for product in result["products"]
        ) or "구매 상품 없음"
    if "revenue" in result:
        return f"구매 {result['purchase_count']}건 · 근사 구매액 {result['revenue']}"
    return f"{result['count']}{unit}"


def _result_reply(data: dict) -> SlackReply:
    title = data["name"]
    status = data["status_label"] or "데이터 없음"
    as_of = data["data_as_of"] or "없음"
    blocks = [_section(
        f"{title} · {status}\n{data['definition']}\n"
        f"출처 {data['source']} · 단위 {data['unit']}\n"
        f"조회 범위 {data['start']} ~ {data['end']} (끝 시각 제외)\n"
        f"데이터 기준 시각 {as_of} · 조회 {len(data['rows']):,}행"
    )]
    for row in data["rows"][:_PREVIEW_ROWS]:
        dimension = f" · {_filter_label(row['dimension_value'])}" if data["dimension"] else ""
        value = _row_summary(row["result"], data["unit"])
        blocks.append(_section(
            f"{row['window_start']} ~ {row['window_end']}{dimension} · {row['status_label']}\n"
            f"{value[:1000]}{'…' if len(value) > 1000 else ''}\n"
            f"갱신 {row['updated_at']} · 버전 {str(row['job_version'])[:128]}"
        ))
    if len(data["rows"]) > _PREVIEW_ROWS:
        blocks.append(_section(f"메시지에 처음 {_PREVIEW_ROWS}행을 표시합니다."))
    if data["row_limit_reached"]:
        blocks.append(_section("조회 상한 1,000행에 도달했습니다. 기간이나 차원 값을 좁혀 주세요."))
    text = f"{title} · {status} · 데이터 기준 시각 {as_of}"
    if not data["rows"]:
        retry = "해당 조건에 조회할 데이터가 없습니다. 다른 기간이나 차원 값을 포함해 자연어로 다시 요청해 주세요."
        text = f"{text}\n{retry}"
        blocks.append(_section(retry))
    return SlackReply({"text": text, "blocks": blocks}, data)


class RealtimeSlack:
    """Simulate an offline mention, confirmation, and result delivery."""

    def __init__(
        self, *, fetch: Fetch, allowed_channels: Iterable[str] = (),
        allowed_users: Iterable[str] = (), resolver: Resolver | None = None,
        category_values: Iterable[str] = (), clock: Callable[[], float] = monotonic,
    ) -> None:
        if isinstance(allowed_channels, str) or isinstance(allowed_users, str):
            raise ValueError("configure Slack IDs as collections of exact IDs")
        self._allowed_channels = frozenset(allowed_channels)
        self._allowed_users = frozenset(allowed_users)
        if isinstance(category_values, str):
            raise ValueError("configure category values as a collection")
        categories = tuple(category_values)
        for value in categories:
            validate_dimension_value("category_top", value)
        self._category_values = frozenset(categories)
        self._fetch = fetch
        self._resolver = resolver
        self._clock = clock
        self._pending: dict[str, _Pending] = {}
        self._lock = Lock()

    def _allowed(self, channel: str, user: str) -> bool:
        return (
            type(channel) is str and bool(channel.strip()) and channel in self._allowed_channels
            and type(user) is str and bool(user.strip()) and user in self._allowed_users
        )

    def mention(self, channel: str, user: str, text: str) -> SlackReply | None:
        if not self._allowed(channel, user):
            return None
        if type(text) is not str or not text.strip() or len(text) > 2_000:
            return SlackReply({"text": f"요청은 2,000자 이내의 문장이어야 합니다. {_RETRY}"})
        if self._resolver is None:
            return SlackReply({
                "text": "지금은 자연어 요청을 해석할 수 없습니다. 해석 기능이 복구되면 자연어로 다시 요청해 주세요.",
            })
        try:
            selection = self._resolver(text)
        except Exception:
            return SlackReply({"text": "자연어 요청을 해석하는 중 오류가 발생했습니다. 잠시 후 자연어로 다시 요청해 주세요."})
        if selection is None:
            return SlackReply({"text": f"요청에서 조회할 지표 또는 조건을 파악하지 못했습니다. {_RETRY}"})
        if type(selection) is not MenuSelection:
            return SlackReply({"text": f"해석된 조회 조건이 올바르지 않습니다. {_RETRY}"})
        if type(selection.metric) is not str or selection.metric not in METRICS:
            return SlackReply({
                "text": "지원하는 실시간 지표가 아닙니다. "
                "지원하는 지표 이름과 조회 기간을 포함해 자연어로 다시 요청해 주세요.",
            })

        try:
            start, end = menu_bounds(selection)
        except Exception:
            return SlackReply({
                "text": "조회 기간, 집계 간격 또는 차원 값이 올바르지 않습니다. "
                "지표에 맞는 창 경계로 최대 24시간의 기간과 유효한 차원 값을 자연어로 다시 요청해 주세요.",
            })
        if selection.dimension == "category_top" and selection.dimension_value not in self._category_values:
            return SlackReply({
                "text": "등록된 카테고리가 아닙니다. 등록된 카테고리 이름을 넣거나 카테고리 조건을 빼고 자연어로 다시 요청해 주세요.",
            })

        selection = replace(selection, start=datetime.fromisoformat(start), end=datetime.fromisoformat(end))
        return self._confirmation(channel, user, selection, start, end)

    def _confirmation(
        self, channel: str, user: str, selection: MenuSelection, start: str, end: str,
    ) -> SlackReply:
        metric = METRICS[selection.metric]
        dimension = f" · {metric.dimension} {_filter_label(selection.dimension_value)}" if metric.dimension else ""
        token = token_urlsafe(24)
        with self._lock:
            now = self._clock()
            self._pending = {
                key: request for key, request in self._pending.items() if request.expires_at > now
            }
            if len(self._pending) >= _MAX_PENDING:
                return SlackReply({"text": "확인 대기 요청이 가득 찼습니다. 잠시 뒤 자연어로 다시 요청해 주세요."})
            self._pending[token] = _Pending(channel, user, selection, now + _CONFIRM_TTL_SECONDS)
        return SlackReply({"text": "실시간 조회 조건을 확인해 주세요.", "blocks": [
            _section(
                f"{metric.name} · {metric.window_minutes}분 창 · {metric.unit}{dimension}\n"
                f"{start} ~ {end} (끝 시각 제외)"
            ),
            {"type": "actions", "elements": [{
                "type": "button", "action_id": _CONFIRM, "text": _plain("보기"), "value": token,
            }]},
        ]})

    def confirm(self, channel: str, user: str, token: str) -> SlackReply | None:
        if not self._allowed(channel, user):
            return None
        with self._lock:
            pending = self._pending.get(token) if type(token) is str else None
        if pending is None:
            return SlackReply({"text": _STALE_CONFIRMATION})
        if (pending.channel, pending.user) != (channel, user):
            return None

        approved = False
        reply = None

        def consume(approval_channel, approval_user, thread, selection, confirmation):
            nonlocal approved
            if (approval_channel, approval_user, thread, selection, confirmation) != (
                pending.channel, pending.user, _OFFLINE_THREAD, pending.selection, token,
            ):
                return False
            with self._lock:
                if self._pending.get(token) is not pending:
                    return False
                del self._pending[token]
                approved = pending.expires_at > self._clock()
                return approved

        def publish(_channel, _user, _thread, data):
            nonlocal reply
            reply = _result_reply(data)
            return "offline-result"

        elp = RealtimeElp(
            fetch=self._fetch,
            allowed_channels=self._allowed_channels,
            allowed_users=self._allowed_users,
            confirm=consume,
            publish=publish,
        )
        receipt = elp.query(channel, user, _OFFLINE_THREAD, pending.selection, token)
        if receipt["ok"]:
            return reply
        if approved:
            return SlackReply({"text": "실시간 조회에 실패했습니다. 잠시 후 같은 조건을 자연어로 다시 요청해 주세요."})
        return SlackReply({"text": _STALE_CONFIRMATION})
