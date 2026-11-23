"""물리 세션 키 관계의 멤버십 분기와 NULL 동등 비교를 검사한다."""
import re
from collections import Counter

import duckdb

import test_stage3_context_join as context_fixture


def test_context_membership_is_not_or_connected_subqueries():
    text = context_fixture.generated_context_queries()["context_sessions"]
    _, branch_start, branch_tail = text.partition('SELECT session_key FROM "t2_fixture_work"."affected_sessions"')
    assert branch_start
    text = branch_start + branch_tail
    assert not re.search(r"\bOR\b", text, re.I)
    assert len(re.findall(r"\bUNION\b", text, re.I)) == 4
    assert not re.search(r"\bUNION\s+ALL\b", text, re.I)
    for dependency in ("affected_sessions", "date_sessions", "context_users", "affected_products", "replace_keys"):
        assert f'"t2_fixture_work"."{dependency}"' in text


def test_context_membership_excludes_unrelated_nulls_and_deduplicates_matches(monkeypatch):
    fixture = context_fixture
    # NULL 키 후보와 서로 다른 영향일에 귀속된 같은 세션 키를 기존 fixture에 추가한다.
    extra_events = (
        fixture.event("unrelated-null", fixture.HISTORY_DAY, "null-history", None, None, None),
        fixture.event("product-with-null-session", fixture.HISTORY_DAY, None, "null-key-user", "p-hit", None),
        fixture.event("history-for-null-session-user", fixture.HISTORY_DAY, "excluded-history",
                      "null-key-user", None, None),
        fixture.event("date-with-null-user", fixture.HISTORY_DAY, "date-anchor", None, None, None),
    )
    monkeypatch.setattr(fixture, "OLD_EVENTS", fixture.OLD_EVENTS + extra_events)
    monkeypatch.setattr(fixture, "SESSION_STARTS", fixture.SESSION_STARTS + (
        ("date-anchor", fixture.DAY), (None, fixture.DAY), (None, fixture.PREVIOUS_DAY),
    ))
    monkeypatch.setattr(fixture, "AFFECTED_SESSIONS", fixture.AFFECTED_SESSIONS | {None})
    monkeypatch.setattr(fixture, "AFFECTED_PRODUCTS", fixture.AFFECTED_PRODUCTS | {None})
    monkeypatch.setattr(fixture, "REPLACE_KEYS", fixture.REPLACE_KEYS | {("dim_category", None)})

    with duckdb.connect(":memory:") as db:
        fixture.load_fixture(db)
        original = fixture.context_rows(db, fixture.ORIGINAL_CONTEXT_SQL)
        db.execute('DROP TABLE "t2_fixture_work"."publish_context"')
        generated = fixture.context_rows(db, *fixture.generated_context_queries().values())
        # 인덱스 없이 SELECT DISTINCT/UNION 자체가 NULL과 복수 일자 키를 하나로 만든다.
        for table, column in zip(fixture.KEY_HELPERS, ("session_key", "key", "session_key"), strict=True):
            assert db.execute(
                f'SELECT count(*) FROM t2_fixture_work."{table}" WHERE "{column}" IS NULL'
            ).fetchone() == (1,)
        assert db.execute(
            "SELECT count(*) FROM t2_fixture_work.date_sessions WHERE session_key = 'date-anchor'"
        ).fetchone() == (1,)

    assert fixture.row_multiset(original) == fixture.row_multiset(generated) == fixture.row_multiset(
        fixture.expected_context()
    )
    events = Counter(row[0] for row in generated)
    assert events["unrelated-null"] == events["product-with-null-session"] == events["history-for-null-session-user"] == 0
    assert events["date-anchor"] == events["date-user-history"] == events["multi-match"] == 1
