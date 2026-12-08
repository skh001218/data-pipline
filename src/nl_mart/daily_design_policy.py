"""Fail closed on unresolved daily-design policy before constructing a plan.

Callers supply unresolved slots from registered metadata and request analysis;
this gate does not infer business definitions from physical column names.
"""

from .planning import Question


_QUESTIONS = {
    "status_scope": Question("status_scope", "어느 상태의 행을 집계할까요?", ()),
    "date_column": Question("date_column", "어느 시각 열을 날짜 기준으로 사용할까요?", ()),
    "timezone": Question("timezone", "어느 시간대의 날짜로 집계할까요?", ()),
    "grain": Question("grain", "어떤 단위로 집계할까요?", ()),
}


def daily_design_question(*, route: str, unresolved: frozenset[str]) -> Question | None:
    """A non-create or unsupported request must never enter the create flow."""
    if route == "query":
        return Question("query_scope", "조회할 지표와 연도·기간·시간대·조건을 확인해 주세요.", ())
    if route == "unsupported":
        return Question("single_source_alternative", "한 테이블의 일별 집계로 범위를 좁힐까요?", ())
    if route != "create" or unresolved - _QUESTIONS.keys():
        raise ValueError("unrecognized_design_policy")
    # Resolve the business population and time anchor before choosing its calendar.
    return next((_QUESTIONS[key] for key in _QUESTIONS if key in unresolved), None)
