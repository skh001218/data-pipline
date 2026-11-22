"""세션 집계, dbt 등록 및 재개방 보고를 PostgreSQL 연결 없이 확인한다."""

import json
import re
from datetime import date
from unittest.mock import MagicMock

import pytest
from jinja2 import Environment, StrictUndefined

from ingest.identity import source_event_id
from test_stage2_dbt import _PROJECT, _VARS, parse

_DATE_VARS = {
    "stage2_processed_date": "2019-10-02",
    "stage2_range_end_date": "2019-10-03",
}


def test_session_aggregation_uses_original_keys_and_utc():
    """원본 복합키, UTC 귀속일, 이벤트 집계 및 장기 세션 임계식을 확인한다."""
    model = _PROJECT / "models" / "fct_sessions.sql"
    assert model.is_file(), "현재 입력을 집계하는 fct_sessions 모델이 없습니다"
    template = Environment(undefined=StrictUndefined).from_string(
        model.read_text(encoding="utf-8")
    )
    rendered = template.render(
        config=lambda *, materialized: "",
        source=lambda schema, table: f"{schema}.{table}",
        stage2_session_context=lambda: {
            "processed_date": _DATE_VARS["stage2_processed_date"],
            "range_end_date": _DATE_VARS["stage2_range_end_date"],
        },
    )
    sql = " ".join(re.sub(r"--[^\n]*", "", rendered).split())

    assert (
        "from stage2_run.silver_events group by session_key, user_id, user_session, data_origin"
        in sql
    )
    assert "min(event_ts_utc) as first_event_ts" in sql
    assert "max(event_ts_utc) as last_event_ts" in sql
    assert "(first_event_ts at time zone 'UTC')::date as session_start_date" in sql
    assert "(last_event_ts at time zone 'UTC')::date as last_event_date" in sql
    assert "count(*) as event_count" in sql
    for event_type in ("view", "cart", "purchase"):
        count_expression = f"count(*) filter (where event_type = '{event_type}')"
        assert f"{count_expression} as {event_type}_event_count" in sql
        assert f"{event_type}_event_count > 0 as has_{event_type}" in sql
    assert (
        "extract(epoch from (last_event_ts - first_event_ts)) > 86400 as long_session"
        in sql
    )
    assert (
        "case when date '2019-10-02' - (last_event_ts at time zone 'UTC')::date >= 1 "
        "then 'final' when date '2019-10-02' = date '2019-10-03' "
        "then 'incomplete_at_boundary' else 'open' end as session_status"
        in sql
    )
    assert sql.endswith("session_status, data_origin from session_events")
    assert "reopened_after_final" not in sql


def test_session_fact_registers_source_and_grain_checks(tmp_path):
    """run staging 의존, 생성 전용 materialization, 키와 origin 검사를 확인한다."""
    result = parse(tmp_path, variables={**_VARS, **_DATE_VARS})
    assert result.returncode == 0, result.stdout + result.stderr

    manifest = json.loads((tmp_path / "target" / "manifest.json").read_text())
    model_id = "model.stage2_v1.fct_sessions"
    assert model_id in manifest["nodes"], "fct_sessions가 dbt 모델로 등록되지 않았습니다"
    model = manifest["nodes"][model_id]
    assert model["config"]["materialized"] == "stage2_fixture_table"
    assert model["depends_on"]["nodes"] == ["source.stage2_v1.stage2_run.silver_events"]

    checks = {
        (node["test_metadata"]["name"], node["column_name"]): node
        for node in manifest["nodes"].values()
        if node["resource_type"] == "test" and node.get("attached_node") == model_id
    }
    assert {
        ("unique", "session_key"),
        ("not_null", "session_key"),
        ("not_null", "user_id"),
        ("relationships", "user_id"),
        ("not_null", "user_session"),
        ("not_null", "session_start_date"),
        ("not_null", "session_status"),
        ("accepted_values", "session_status"),
        ("not_null", "data_origin"),
        ("accepted_values", "data_origin"),
    } <= checks.keys()
    assert checks[("accepted_values", "data_origin")]["test_metadata"]["kwargs"][
        "values"
    ] == ["real"]
    assert checks[("relationships", "user_id")]["depends_on"]["nodes"] == [
        "model.stage2_v1.dim_user",
        model_id,
    ]

    statuses = checks[("accepted_values", "session_status")]["test_metadata"]["kwargs"]
    assert statuses["values"] == ["open", "final", "incomplete_at_boundary"]

    previous = manifest["sources"]["source.stage2_v1.stage2_run.session_index_previous"]
    silver = manifest["sources"]["source.stage2_v1.stage2_run.silver_events"]
    assert (previous["database"], previous["schema"], previous["identifier"]) == (
        silver["database"], silver["schema"], "session_index_previous",
    )
    index = manifest["nodes"]["model.stage2_v1.session_index"]
    assert index["config"]["materialized"] == "stage2_fixture_table"
    assert index["depends_on"]["nodes"] == [model_id]
    index_sql = Environment(undefined=StrictUndefined).from_string(index["raw_code"]).render(
        config=lambda *, materialized: "",
        ref=lambda relation: relation,
    )
    assert " ".join(re.sub(r"--[^\n]*", "", index_sql).split()) == (
        "select session_key, session_start_date, first_event_ts, last_event_ts, "
        "last_event_date, session_status as status from fct_sessions"
    )


@pytest.mark.parametrize(
    ("key", "value", "message"),
    [
        ("stage2_processed_date", None, "stage2_processed_date"),
        ("stage2_range_end_date", None, "stage2_range_end_date"),
        ("stage2_processed_date", "2019-10-04", "stage2_range_end_date"),
        ("stage2_processed_date", "2019-02-30", "day is out of range for month"),
    ],
)
def test_session_context_rejects_invalid_dates(tmp_path, key, value, message):
    """날짜 누락과 달력 오류, 처리일이 적재 범위 밖인 입력을 parse에서 거부한다."""
    variables = {**_VARS, **_DATE_VARS}
    if value is None:
        variables.pop(key)
    else:
        variables[key] = value

    result = parse(tmp_path, variables=variables)

    assert result.returncode != 0, "잘못된 세션 날짜 입력이 dbt parse를 통과했습니다"
    assert message in result.stdout + result.stderr


_REPORT_IDS = [source_event_id("a" * 64, number) for number in range(1, 8)]


@pytest.mark.parametrize(
    ("previous_ids", "current_rows", "expected_keys"),
    [
        pytest.param(
            {_REPORT_IDS[0], _REPORT_IDS[1]},
            [
                (_REPORT_IDS[0], "5|same", "final"),
                (_REPORT_IDS[1], "6|changed", "final"),
                (_REPORT_IDS[2], "3|z", "final"),
                (_REPORT_IDS[3], "1|a", "final"),
                (_REPORT_IDS[4], "3|z", "final"),
                (_REPORT_IDS[5], "2|open", "open"),
                (_REPORT_IDS[6], "4|new", None),
            ],
            ["1|a", "3|z"],
            id="new-ids-only",
        ),
        pytest.param(
            set(), [(_REPORT_IDS[0], "1|a", "final")], ["1|a"], id="first-day-with-final-session",
        ),
        pytest.param(
            set(), [(_REPORT_IDS[0], "1|a", None)], [], id="first-publication",
        ),
    ],
)
def test_session_reopen_report_uses_new_current_day_ids(previous_ids, current_rows, expected_keys):
    """같은 ID를 제외하고 이전 final 키만 중복 없이 정렬해 반환한다."""
    from ingest.session_quality import session_reopen_report

    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchall.return_value = current_rows
    processing_day = date(2019, 10, 2)

    report = session_reopen_report(
        connection,
        schema="t2_report",
        table="fixture_events",
        processed_date=processing_day,
        previous_d_source_event_ids=previous_ids,
    )

    assert report == {
        "reopened_after_final_keys": expected_keys,
        "reopened_after_final_count": len(expected_keys),
    }
    cursor.execute.assert_called_once()
    query, parameters = cursor.execute.call_args.args
    statement = " ".join(query.as_string().split())
    assert 'from "t2_report"."fixture_events" as candidate' in statement
    assert 'left join "t2_report"."session_index_previous" as previous' in statement
    assert "on previous.session_key = candidate.session_key" in statement
    assert "where candidate.event_date = %s and candidate.data_origin = 'real'" in statement
    assert parameters == (processing_day,)
