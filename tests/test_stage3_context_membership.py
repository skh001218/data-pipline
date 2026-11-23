"""게시 문맥의 집합 멤버십을 OR 하위계획으로 되돌리지 않도록 검사한다."""
import re
from collections import Counter

import duckdb

import test_stage3_context_join as context_fixture
from test_stage3_context_join import context_sql


def test_context_membership_is_not_or_connected_subqueries():
    # 저장 실제 추정계획에서 user IN이 비해시 Materialize SubPlan으로 남은 경계다.
    text=context_sql()
    selected=re.search(r"context_sessions AS\s*\((.*?)\)\s*SELECT e\.source_event_id",text,re.S)
    assert selected is not None
    assert not re.search(r"\bOR\b",selected.group(1)), "OR-connected membership prevents top-level semi-join conversion"


def test_context_membership_excludes_unrelated_nulls_and_deduplicates_matches(monkeypatch):
    # 기존 16개 이벤트에 상품과 카테고리가 NULL인 비관련 세션 이벤트만 추가한다.
    unrelated_null = context_fixture.event(
        "unrelated-null", context_fixture.HISTORY_DAY, "null-history", "u-null", None, None
    )
    monkeypatch.setattr(
        context_fixture, "OLD_EVENTS", context_fixture.OLD_EVENTS + (unrelated_null,)
    )

    with duckdb.connect(":memory:") as db:
        context_fixture.load_fixture(db)
        original = context_fixture.context_rows(db, context_fixture.ORIGINAL_CONTEXT_SQL)
        db.execute('DROP TABLE "t2_fixture_work"."publish_context"')
        generated = context_fixture.context_rows(db, context_sql())

    assert (
        context_fixture.row_multiset(original)
        == context_fixture.row_multiset(generated)
        == context_fixture.row_multiset(context_fixture.expected_context())
    )
    # 세 조건을 모두 충족하는 세션의 유일한 이벤트는 한 번만 반환된다.
    sessions = Counter(row[3] for row in generated)
    assert sessions["null-history"] == 0
    assert sessions["multi-history"] == 1
