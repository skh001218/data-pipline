"""Validate L1 responses and provide the scripted adapter for the offline harness."""

import json
from collections import deque
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol


MAX_REPAIRS = 2
MENU_GUIDANCE = "자연어 요청을 처리하지 못했습니다. 메뉴 조회를 이용해 주세요."


class FormatError(StrEnum):
    INVALID_JSON = "invalid_json"
    SCHEMA_MISMATCH = "schema_mismatch"


class DraftError(StrEnum):
    INVALID_CONFIGURATION = "invalid_configuration"
    DATA_UNAVAILABLE = "data_unavailable"
    ROUTE_MISMATCH = "route_mismatch"
    ORIGINAL_ROWS_REQUIRED = "original_rows_required"
    MODEL_TRAINING = "model_training"


class BackendError(StrEnum):
    ABNORMAL_EXIT = "abnormal_exit"
    BACKEND_DISABLED = "backend_disabled"
    TIMEOUT = "timeout"
    LOGIN_EXPIRED = "login_expired"
    USAGE_LIMIT = "usage_limit"
    BUDGET_EXCEEDED = "budget_exceeded"


@dataclass(frozen=True)
class AdapterRequest:
    prompt: str
    repair_for: FormatError | DraftError | None = None


@dataclass(frozen=True)
class RawResponse:
    text: str


type ScriptedOutcome = RawResponse | BackendError


class Adapter(Protocol):
    def respond(self, request: AdapterRequest) -> ScriptedOutcome: ...


class ScriptedAdapter:
    """Consume one prepared outcome per request, retaining the requests for assertions."""

    def __init__(self, outcomes: Iterable[ScriptedOutcome]) -> None:
        self._outcomes = deque(outcomes)
        self._requests: list[AdapterRequest] = []

    @property
    def requests(self) -> tuple[AdapterRequest, ...]:
        return tuple(self._requests)

    def respond(self, request: AdapterRequest) -> ScriptedOutcome:
        if not self._outcomes:
            raise RuntimeError("The scripted adapter needs another prepared outcome.")
        self._requests.append(request)
        return self._outcomes.popleft()


@dataclass(frozen=True)
class Success:
    answer: str


@dataclass(frozen=True)
class Failure:
    reason: FormatError | DraftError | BackendError

    @property
    def needs_human_review(self) -> bool:
        return isinstance(self.reason, (FormatError, DraftError)) and self.reason is not DraftError.MODEL_TRAINING

    @property
    def guidance(self) -> str:
        if self.reason is DraftError.DATA_UNAVAILABLE:
            return "허용된 소스에 그 데이터가 없습니다. 사람이 요청을 다시 확인해야 합니다."
        if self.reason is DraftError.MODEL_TRAINING:
            return "지금은 모델을 학습할 수 없습니다. 기존 데이터의 집계나 기간별 추이를 요청해 주세요."
        if isinstance(self.reason, DraftError):
            return f"설정 검증에 실패했습니다. 사람의 검토가 필요합니다. {MENU_GUIDANCE}"
        if self.needs_human_review:
            return f"응답 형식 오류로 사람의 검토가 필요합니다. {MENU_GUIDANCE}"
        return MENU_GUIDANCE


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON field.")
        result[key] = value
    return result


def _invalid_constant(value: str) -> None:
    raise ValueError("Non-JSON constant.")


def parse_object(response: RawResponse) -> dict[str, object] | FormatError:
    try:
        payload = json.loads(response.text, object_pairs_hook=_unique_object,
                             parse_constant=_invalid_constant)
    except (ValueError, RecursionError):
        return FormatError.INVALID_JSON
    if not isinstance(payload, dict):
        return FormatError.SCHEMA_MISMATCH
    return payload


def validate_answer(response: RawResponse) -> Success | FormatError:
    payload = parse_object(response)
    if isinstance(payload, FormatError):
        return payload

    if payload.keys() != {"answer"}:
        return FormatError.SCHEMA_MISMATCH
    answer = payload["answer"]
    if not isinstance(answer, str) or not answer.strip():
        return FormatError.SCHEMA_MISMATCH
    return Success(answer)


def run_offline[T](
    prompt: str,
    adapter: Adapter,
    validate_response: Callable[[RawResponse], T | FormatError | DraftError] = validate_answer,
) -> T | Failure:
    request = AdapterRequest(prompt)
    repairs = 0
    while True:
        outcome = adapter.respond(request)
        if isinstance(outcome, BackendError):
            return Failure(outcome)
        validated = validate_response(outcome)
        if not isinstance(validated, (FormatError, DraftError)):
            return validated
        if repairs == MAX_REPAIRS:
            return Failure(validated)
        request = AdapterRequest(prompt, repair_for=validated)
        repairs += 1
