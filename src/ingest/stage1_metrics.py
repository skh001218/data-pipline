"""v1 지표 SQL을 합성 분석 관계에서 검산한다."""
from collections.abc import Iterable
from datetime import date, datetime
from pathlib import Path

import duckdb


_SQL = Path(__file__).resolve().parents[2] / "sql/stage1_candidate"
_RULE_VERSION = "metrics-definition-v1-draft-a1-r2-b0d0b4c7-candidate"
_RULE_AUDIT = {
    "design_status": "DESIGN_PASS",
    "decision_document": "ALF-S1-METRICS-A1 r2",
    "decision_sha256": "b0d0b4c7410504532fcaa08c408a45cece8a5adc611b03547caed1d4abb85f8f",
    "verdict_sha256": "848efdb66006ec4668c22e98b8c80f6980ef8d0222b28e60d57282c986ad1886",
    "first_purchase_category_key_scope": "FIRST_ORDER_PURCHASE_FIXTURE",
    "rfm_all_prices_missing_group": "M 미정",
}
_SCOPE_OUTPUTS = {
    "sessions": True,
    "sessions_by_start_day": False,
    "sessions_by_utc_start_time": False,
    "category_reach": False,
    "ordered_product_funnel": True,
    "first_view_prices": False,
    "cart_7day": True,
    "orders": True,
    "first_purchase_category": False,
    "first_purchase_category_code_observations": False,
    "first_purchase_category_diagnostics": True,
    "cohort_retention": False,
}
_RFM_OUTPUTS = {"rfm_population": True, "rfm_scores": False, "rfm_policy": True}


def _load_sql(connection, name):
    """고정된 후보 SQL 파일을 메모리 연결에서 실행한다."""
    connection.execute((_SQL / (name + ".sql")).read_text(encoding="utf-8"))


def _collect(connection, outputs):
    """정해진 집계 뷰를 읽고 후보 버전과 기존 분모 0 정책을 적용한다."""
    report = {}
    for name, single_row in outputs.items():
        cursor = connection.execute(f"SELECT * FROM report_{name}")
        columns = [column[0] for column in cursor.description]
        rows = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
        for row in rows:
            for value in row.values():
                if isinstance(value, dict) and value.get("status") == "PENDING_ZERO_DENOMINATOR":
                    del value["value"]
        report[name] = rows[0] if single_row else rows
    report["first_purchase_category_diagnostics"]["rule_version"] = _RULE_VERSION
    return report


def _checked_utc_rows(rows, timestamp_index):
    """fixture의 시각이 초 정밀도 UTC 표현인지 검사해 전달한다."""
    for row in rows:
        timestamp = row[timestamp_index]
        if type(timestamp) is not datetime or timestamp.tzinfo is not None or timestamp.microsecond:
            raise ValueError("fixture 시각은 초 정밀도의 UTC datetime이어야 합니다")
        yield row


def calculate_fixture_metrics(
    sessions: Iterable[tuple],
    events: Iterable[tuple],
    *,
    observation_start: date,
    observation_end: date,
    tracking_days: int | None = None,
) -> dict:
    """호출자가 준 UTC 날짜 경계와 세션 상태로 기준·민감도 집계를 반환한다.

    세션과 이벤트 열 순서는 fixture_contract.sql에 정의한다.
    기존 7열 이벤트는 8번째 관측 category_code가 결측인 것으로 처리한다.
    고정 추적은 양의 정수 tracking_days를 명시한 경우에만 계산한다.
    후보 규칙 버전과 검토 문서의 근거를 함께 반환한다.
    """
    if (type(observation_start) is not date or type(observation_end) is not date
            or observation_start >= observation_end):
        raise ValueError("관측 시작·종료는 오름차순 UTC 날짜여야 합니다")
    if tracking_days is not None and (type(tracking_days) is not int or not 0 < tracking_days < 2**63):
        raise ValueError("tracking_days는 BIGINT 범위의 양의 정수여야 합니다")

    with duckdb.connect(":memory:", config={
        "enable_external_access": "false",
        "autoload_known_extensions": "false",
        "autoinstall_known_extensions": "false",
        "max_temp_directory_size": "0B",
        "threads": "1",
    }) as connection:
        _load_sql(connection, "fixture_contract")
        connection.execute("INSERT INTO observation VALUES (?, ?)", [observation_start, observation_end])
        session_rows = list(_checked_utc_rows(sessions, 3))
        if session_rows:
            connection.executemany("INSERT INTO fixture_sessions VALUES (?, ?, ?, ?)", session_rows)
        event_rows = [
            (*row, None) if len(row) == 7 else row
            for row in _checked_utc_rows(events, 1)
        ]
        if event_rows:
            connection.executemany("INSERT INTO fixture_events VALUES (?, ?, ?, ?, ?, ?, ?, ?)", event_rows)
        if connection.execute("SELECT EXISTS (SELECT 1 FROM clipped_final_sessions)").fetchone()[0]:
            raise ValueError("관측 구간과 겹치는 final fixture 세션은 전체 이벤트가 관측되어야 합니다")
        _load_sql(connection, "sessions")
        _load_sql(connection, "cart")
        _load_sql(connection, "orders_cohorts")
        _load_sql(connection, "rfm")
        outputs = _SCOPE_OUTPUTS
        if tracking_days is not None:
            connection.execute("INSERT INTO tracking_config VALUES (?)", [tracking_days])
            outputs = outputs | {"fixed_tracking": True}

        connection.execute("INSERT INTO analysis_scope VALUES (false)")
        final = _collect(connection, outputs | _RFM_OUTPUTS)
        connection.execute("UPDATE analysis_scope SET include_nonfinal = true")
        sensitivity = _collect(connection, outputs)
        if tracking_days is None:
            final["fixed_tracking"] = {"status": "NOT_REQUESTED"}
            sensitivity["fixed_tracking"] = {"status": "NOT_REQUESTED"}
        return {
            "final": final,
            "sensitivity": sensitivity,
            "rule_version": _RULE_VERSION,
            "rule_audit": _RULE_AUDIT.copy(),
        }
