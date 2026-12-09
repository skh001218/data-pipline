"""Translate a Slack reply into an answer for the current Stage 2 question."""

import json

from .data_pipline_design import DesignReview
from .offline_adapter import RawResponse, parse_object
from .planning import Question


_EXAMPLE_KEY = "example_calculation"
_EXAMPLE_CONFIRMATIONS = frozenset({
    "맞아요", "맞습니다", "네 맞아요", "네, 맞아요", "네 맞습니다", "네, 맞습니다",
    "예 맞아요", "예, 맞아요", "예 맞습니다", "예, 맞습니다", "계산이 맞아요", "계산이 맞습니다",
    "confirm", "confirmed", "correct", "that's correct", "yes, that's correct", "yes, correct",
})


def _choices(detail: DesignReview | Question) -> dict[str, tuple[str, ...]]:
    questions = detail.questions if isinstance(detail, DesignReview) else (detail,)
    return {question.key: question.options for question in questions}


def parse_answer(text: str, detail: DesignReview | Question, *, explicit: bool = False) -> str | dict[str, str] | None:
    """Return an answer only when the current question determines its meaning."""
    text = text.strip()
    if not text or len(text) > 600:
        return None

    choices = _choices(detail)
    if text.startswith(("{", "[", '"', "'", "“", "”", "‘", "’", "`")):
        payload = parse_object(RawResponse(text))
        if not isinstance(payload, dict) or payload.keys() != choices.keys() or not choices:
            return None
        answer = {
            key: value for key, value in payload.items()
            if isinstance(value, str) and value in choices[key]
        }
        if answer.keys() != choices.keys():
            return None
        return answer if isinstance(detail, DesignReview) else answer[detail.key]

    if isinstance(detail, Question) and not detail.options:
        return text if explicit else None
    if len(choices) != 1:
        return None
    (key, options), = choices.items()
    if (isinstance(detail, DesignReview) and detail.kind == "examples"
            and key == _EXAMPLE_KEY and text.removesuffix(".").lower() in _EXAMPLE_CONFIRMATIONS):
        text = "confirm"
    if text not in options:
        return None
    return {key: text} if isinstance(detail, DesignReview) else text


def answer_guide(detail: DesignReview | Question) -> str:
    if isinstance(detail, Question) and not detail.options:
        return "이 스레드에 `stage2 answer 답변` 형식으로 답해 주세요."

    choices = _choices(detail)
    lines = ["이 스레드에 아래 선택지를 그대로 입력해 주세요." if len(choices) == 1 else
             "이 스레드에 아래 질문마다 선택지 하나를 골라 JSON으로 답해 주세요."]
    if (isinstance(detail, DesignReview) and detail.kind == "examples"
            and "confirm" in choices.get(_EXAMPLE_KEY, ())):
        lines[0] = "계산이 맞으면 이 스레드에 ‘네, 맞아요’라고 답해 주세요."
    lines.extend(f"{key} · {', '.join(options)}" for key, options in choices.items() if options)
    if choices and all(choices.values()):
        example = json.dumps({key: options[0] for key, options in choices.items()},
                             ensure_ascii=False, separators=(",", ":"))
        lines.append(f'JSON을 쓸 때는 곧은 큰따옴표(")를 사용해 주세요. 예시: stage2 answer {example}')
    return "\n".join(lines)
