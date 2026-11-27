import sqlite3
from collections import Counter

import pytest

from generalization.pattern_compare import comparison_sql


def compare(observed, expected, width):
    # 식별자는 메모리 DB 안에 두고 비교 결과의 숫자만 반환한다.
    with sqlite3.connect(":memory:") as db:
        columns = ", ".join(f"key_{i}" for i in range(width)) + ", value"
        db.execute(f"CREATE TABLE observed ({columns})")
        db.execute(f"CREATE TABLE expected ({columns})")
        placeholders = ", ".join("?" for _ in range(width + 1))
        db.executemany(f"INSERT INTO observed VALUES ({placeholders})", observed)
        db.executemany(f"INSERT INTO expected VALUES ({placeholders})", expected)
        cursor = db.execute(comparison_sql(
            "SELECT * FROM observed", "SELECT * FROM expected", width
        ))
        names = [column[0] for column in cursor.description]
        rows = cursor.fetchall()
        assert len(rows) == 1
        assert all(type(value) is int for value in rows[0])
        return dict(zip(names, rows[0]))


def oracle(observed, expected, width):
    # SQL과 독립적인 다중집합 및 전체 키 유일성 판정이다.
    return int(
        bool(observed) and bool(expected)
        and Counter(observed) == Counter(expected)
        and len({row[:width] for row in observed}) == len(observed)
        and len({row[:width] for row in expected}) == len(expected)
    )


@pytest.mark.parametrize("width,observed,expected", [
    (1, [("a", 1), ("b", 2)], [("b", 2), ("a", 1)]),
    (1, [("a", 1)], [("b", 1)]),
    (1, [("a", 1), ("b", 2)], [("a", 2), ("b", 1)]),
    (2, [("day1", "x", 1), ("day2", "y", 1)],
        [("day1", "y", 1), ("day2", "x", 1)]),
    (2, [("day1", "x", 2), ("day1", "y", 3)],
        [("day1", "y", 3), ("day1", "x", 2)]),
    (2, [("a|b", "c", 1)], [("a", "b|c", 1)]),
    (1, [("a", None)], [("a", 0)]),
    (1, [(None, None)], [(None, None)]),
    (2, [(None, "x", 1)], [("x", None, 1)]),
    (2, [(None, "x", None)], [(None, "x", None)]),
    (1, [("a", 1), ("a", 1)], [("a", 1)]),
    (1, [("a", 1), ("a", 1)], [("a", 1), ("a", 1)]),
    (1, [("a", 1), ("a", 2)], [("a", 1), ("a", 2)]),
    (1, [(None, 1), (None, 1)], [(None, 1), (None, 1)]),
    (1, [], []),
    (1, [("a", 1)], []),
    (1, [], [("a", 1)]),
])
def test_matches_independent_oracle(width, observed, expected):
    result = compare(observed, expected, width)
    assert result["is_match"] == oracle(observed, expected, width)
    assert result["observed_row_count"] == len(observed)
    assert result["expected_row_count"] == len(expected)


def test_duplicate_and_multiplicity_diagnostics():
    result = compare([("a", 1), ("a", 1)], [("a", 1)], 1)
    assert result["observed_duplicate_grain_count"] == 1
    assert result["expected_duplicate_grain_count"] == 0
    assert result["mismatched_group_count"] == 1


def test_projection_is_only_fixed_numeric_counts():
    result = compare([("private-native-id", 7)], [("other-native-id", 7)], 1)
    assert set(result) == {
        "observed_row_count", "expected_row_count",
        "observed_duplicate_grain_count", "expected_duplicate_grain_count",
        "mismatched_group_count", "is_match",
    }
    assert "private" not in repr(result)
    assert "native-id" not in repr(result)


def test_minimal_selects_and_nested_cte_use_positional_columns():
    # 외부 열 이름과 무관하게 내부 고정 별칭으로 비교한다.
    with sqlite3.connect(":memory:") as db:
        row = db.execute(comparison_sql(
            "WITH source AS (SELECT 'synthetic' AS actor_id, 2 AS order_count) "
            "SELECT * FROM source",
            "SELECT 'synthetic' AS unrelated_name, 2 AS another_name",
            1,
        )).fetchone()
    assert row == (1, 1, 0, 0, 0, 1)


@pytest.mark.parametrize("width", [1, 2])
def test_small_multisets_against_independent_oracle(width):
    from itertools import combinations_with_replacement

    # NULL과 0, 서로 다른 키 및 동일 키의 다른 값을 함께 검증한다.
    domain = [(None,) * width + (None,), (None,) * width + (0,),
              ("synthetic",) * width + (0,)]
    samples = [()] + [(row,) for row in domain]
    samples += list(combinations_with_replacement(domain, 2))
    for observed in samples:
        for expected in samples:
            assert compare(observed, expected, width)["is_match"] == oracle(
                observed, expected, width
            )


@pytest.mark.parametrize("width", [0, 4, -1, True, False, 1.0, "1", None])
def test_rejects_unsupported_grain_width(width):
    with pytest.raises(ValueError, match="grain_width"):
        comparison_sql("SELECT 1, 2", "SELECT 1, 2", width)


@pytest.mark.parametrize("invalid", [None, 1, "", "  "])
def test_rejects_missing_select_without_echoing_input(invalid):
    for observed, expected in [(invalid, "SELECT 1, 2"), ("SELECT 1, 2", invalid)]:
        with pytest.raises(ValueError, match="nonempty SQL"):
            comparison_sql(observed, expected, 1)
