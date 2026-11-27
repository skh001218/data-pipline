"""신뢰된 내부 SELECT의 키별 결과를 DB 내부에서 비교한다."""


def comparison_sql(observed_select: str, expected_select: str, grain_width: int) -> str:
    """숫자 집계 한 행을 반환하는 PostgreSQL 호환 SQL을 만든다.

    입력은 내부 쿼리 빌더/MetricFlow가 만든 단일 SELECT(종결 세미콜론
    없음)여야 한다. 사용자 또는 Slack 입력을 전달해서는 안 된다.
    각 SELECT는 키 1~3개, metric 값 순서로 열을 반환해야 하며
    양쪽 대응 열의 DB 자료형과 비교 의미는 호출자가 맞춰야 한다.
    원래 열 이름 대신 위치로 k0~k2와 metric_value를 부여한다.

    is_match는 비어 있지 않은 양쪽 결과의 전체 키가 각각 유일하고,
    키와 값의 다중집합이 같을 때만 1이다. NULL은 NULL끼리 같고
    0과는 다르다. 중복 키 수는 중복된 키 그룹의 수이다.
    식별자와 원본 행은 DB 안에 남는다. 실행 기능은 제공하지 않는다.
    """
    if type(grain_width) is not int or grain_width not in (1, 2, 3):
        raise ValueError("grain_width must be 1, 2, or 3")
    if any(not isinstance(sql, str) or not sql.strip()
           for sql in (observed_select, expected_select)):
        raise ValueError("both inputs must be nonempty SQL")

    keys = ", ".join(f"k{i}" for i in range(grain_width))
    columns = f"{keys}, metric_value"
    # UNION ALL과 GROUP BY로 NULL을 포함한 전체 튜플의 개수를 비교한다.
    # 키를 문자열로 합치거나 해시로 바꾸지 않아 식별자 충돌을 피한다.
    return f"""WITH
_pc_observed ({columns}) AS (
{observed_select.strip()}
),
_pc_expected ({columns}) AS (
{expected_select.strip()}
),
_pc_tagged AS (
    SELECT {columns}, 1 AS observed_n, 0 AS expected_n FROM _pc_observed
    UNION ALL
    SELECT {columns}, 0 AS observed_n, 1 AS expected_n FROM _pc_expected
),
_pc_groups AS (
    SELECT {columns}, SUM(observed_n) AS observed_n,
           SUM(expected_n) AS expected_n
    FROM _pc_tagged
    GROUP BY {columns}
),
_pc_observed_duplicates AS (
    SELECT {keys} FROM _pc_observed GROUP BY {keys} HAVING COUNT(*) > 1
),
_pc_expected_duplicates AS (
    SELECT {keys} FROM _pc_expected GROUP BY {keys} HAVING COUNT(*) > 1
),
_pc_counts AS (
    SELECT
        (SELECT COUNT(*) FROM _pc_observed) AS observed_row_count,
        (SELECT COUNT(*) FROM _pc_expected) AS expected_row_count,
        (SELECT COUNT(*) FROM _pc_observed_duplicates)
            AS observed_duplicate_grain_count,
        (SELECT COUNT(*) FROM _pc_expected_duplicates)
            AS expected_duplicate_grain_count,
        (SELECT COUNT(*) FROM _pc_groups WHERE observed_n <> expected_n)
            AS mismatched_group_count
)
SELECT observed_row_count, expected_row_count,
       observed_duplicate_grain_count, expected_duplicate_grain_count,
       mismatched_group_count,
       CASE WHEN observed_row_count > 0 AND expected_row_count > 0
                 AND observed_duplicate_grain_count = 0
                 AND expected_duplicate_grain_count = 0
                 AND mismatched_group_count = 0
            THEN 1 ELSE 0 END AS is_match
FROM _pc_counts"""
