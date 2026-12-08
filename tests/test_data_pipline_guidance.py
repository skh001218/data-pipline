import json
from pathlib import Path


DOCS = Path(__file__).resolve().parents[1] / "docs" / "data-pipline-agent"


def test_candidate_descriptions_cover_only_the_documented_elp_tools():
    def unique_object(pairs):
        result = dict(pairs)
        assert len(result) == len(pairs), "duplicate JSON keys"
        return result

    candidate = json.loads(
        (DOCS / "tool-descriptions.ko.json").read_text(encoding="utf-8"),
        object_pairs_hook=unique_object,
    )
    assert set(candidate) == {"status", "tools"}
    assert candidate["status"] == "candidate"
    descriptions = candidate["tools"]
    assert set(descriptions) == {
        "elp metrics list",
        "elp source describe",
        "elp query",
        "elp mart draft",
        "elp mart approve",
        "elp mart status",
    }
    assert all(isinstance(value, str) and value.strip() for value in descriptions.values())


def test_tool_descriptions_preserve_confirmation_and_status_boundaries():
    descriptions = json.loads(
        (DOCS / "tool-descriptions.ko.json").read_text(encoding="utf-8")
    )["tools"]
    query = descriptions["elp query"]
    assert "[보기]로 확인된" in query
    assert "조건을 바꾸면 새 확인" in query
    assert "Slack 스레드에 직접 게시" in query

    draft = descriptions["elp mart draft"]
    assert "예시 행과 표본 결과는 Slack 스레드에 직접 게시" in draft
    assert "전체 실행과 게시를 시작하지 않습니다" in draft

    approval = descriptions["elp mart approve"]
    assert "[만들기]를 누른 경우에만" in approval
    assert "승인본 해시를 검증한 뒤" in approval

    status = descriptions["elp mart status"]
    assert "초안 생성, 승인 또는 게시를 시작하지 않습니다" in status
    assert "게시 완료가 확인된 경우에만" in status
    assert "카드 ID와 내부 경로는 표시하지 않습니다" in status


def test_turn_guidance_preserves_the_user_facing_contract():
    guidance = (DOCS / "turn-guidance.ko.md").read_text(encoding="utf-8")
    for boundary in (
        "현재 세션에 등록된 도구와 이름이 일치하는 설명만 사용",
        "한 턴에 1~2개만",
        "명시적 시간대",
        "[보기] 확인을 받은 뒤 조회",
        "[만들기]를 누르고 도구가",
        "결과 전달(D-24)",
        "카드 ID, 승인 토큰·해시, 내부 경로, 원시 오류를 포함하지 않는다",
        "상태를 확인할 수 없어요",
        "지원하는 대안(D-25)",
        "메뉴·선택형 조회, 직접 SQL 실행, 실시간 마트 생성을 대안으로 안내하지 않는다",
        "현재 도구가 확인해 준 등록 지표",
    ):
        assert boundary in guidance
