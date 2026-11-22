"""현재 입력의 일별 KPI와 dbt 모델 선언을 연결 없이 검증한다."""

import json
from datetime import date
from decimal import Decimal

import duckdb
from jinja2 import Environment, FileSystemLoader, StrictUndefined

from test_stage2_dbt import _PROJECT, parse


_PROCESSED_DATE = date(2019, 10, 3)


def _daily_kpi_rows(*, empty_input=False):
    """실제 모델과 날짜 매크로를 합성 팩트에 연결한다."""
    environment = Environment(loader=FileSystemLoader(_PROJECT), undefined=StrictUndefined)
    environment.globals.update(
        config=lambda **_: "",
        ref=lambda name: name,
        stage2_session_context=lambda: {"processed_date": _PROCESSED_DATE.isoformat()},
        stage2_mart_dates=lambda: environment.get_template(
            "macros/stage2_mart_dates.sql"
        ).module.stage2_mart_dates(),
    )
    query = environment.get_template("models/mart_daily_kpi.sql").render()
    input_limit = "limit 0" if empty_input else ""
    with duckdb.connect(":memory:") as db:
        return db.execute(f"""
            with fct_sessions(session_key, user_id, user_session, session_start_date,
                              session_status, has_view, has_cart, has_purchase,
                              data_origin) as (
                values
                    ('u1|same', 'u1', 'same', date '2019-10-01',
                     'final', true, false, true, 'real'),
                    ('u2|same', 'u2', 'same', date '2019-10-01',
                     'final', false, true, true, 'real'),
                    ('u1|next', 'u1', 'next', date '2019-10-01',
                     'open', true, false, false, 'real'),
                    ('u3|next', 'u3', 'next', date '2019-10-01',
                     'incomplete_at_boundary', false, false, false, 'real'),
                    ('u2|nulls', 'u2', 'nulls', date '2019-10-02',
                     'incomplete_at_boundary', false, false, true, 'real'),
                    ('u4|replay', 'u4', 'replay', date '2019-10-01',
                     'final', true, true, true, 'replay'),
                    ('u5|fault', 'u5', 'fault', date '2019-10-02',
                     'final', true, true, true, 'fault_test')
                {input_limit}
            ),
            fct_orders(session_key, order_ts, purchase_price_sum, data_origin) as (
                values
                    ('u1|same', timestamp '2019-10-02 00:01:00',
                     12.345678901234567890::decimal(38, 18), 'real'),
                    ('u2|same', timestamp '2019-10-02 00:02:00',
                     12.345678901234567890, 'real'),
                    ('u2|nulls', timestamp '2019-10-02 00:03:00', null, 'real'),
                    ('u2|nulls', timestamp '2019-10-02 00:03:00', 999, 'replay'),
                    ('u4|replay', timestamp '2019-10-01 00:01:00', 888, 'real'),
                    ('u5|fault', timestamp '2019-10-02 00:01:00', 777, 'fault_test')
                {input_limit}
            ),
            actual as ({query})
            select session_start_date, session_scope, active_users, sessions,
                   view_sessions, cart_sessions, purchase_sessions, orders,
                   approx_revenue, purchase_session_rate_numerator,
                   purchase_session_rate_denominator, purchase_session_rate,
                   metrics_rule_version, data_origin
            from actual
            order by session_start_date, session_scope
        """).fetchall()


def test_daily_kpi_uses_only_real_sessions_and_orders_by_start_date_and_scope():
    """복합 세션 키, 두 범위의 지표, 고정소수점 금액과 NULL을 확인한다."""
    rows = _daily_kpi_rows()
    october_1 = date(2019, 10, 1)
    october_2 = date(2019, 10, 2)
    revenue = Decimal("24.691357802469135780")
    assert rows == [
        (october_1, "all_states", 3, 4, 2, 1, 2, 2, revenue, 2, 4, 0.5, "v1", "real"),
        (october_1, "final", 2, 2, 1, 1, 2, 2, revenue, 2, 2, 1, "v1", "real"),
        (october_2, "all_states", 1, 1, 0, 0, 1, 1, None, 1, 1, 1, "v1", "real"),
        (october_2, "final", 0, 0, 0, 0, 0, 0, None, 0, 0, None, "v1", "real"),
        (_PROCESSED_DATE, "all_states", 0, 0, 0, 0, 0, 0, None, 0, 0, None, "v1", "real"),
        (_PROCESSED_DATE, "final", 0, 0, 0, 0, 0, 0, None, 0, 0, None, "v1", "real"),
    ]
    assert isinstance(rows[0][8], Decimal)


def test_daily_kpi_emits_both_scopes_for_processed_date_without_input():
    """현재 후보에 세션이 없어도 명시 처리일에 두 범위를 만든다."""
    assert _daily_kpi_rows(empty_input=True) == [
        (_PROCESSED_DATE, "all_states", 0, 0, 0, 0, 0, 0, None, 0, 0, None, "v1", "real"),
        (_PROCESSED_DATE, "final", 0, 0, 0, 0, 0, 0, None, 0, 0, None, "v1", "real"),
    ]


def test_daily_kpi_registers_fixture_materialization_and_grain_checks(tmp_path):
    """후보 전용 materialization과 날짜·범위 그레인 및 real 검사를 확인한다."""
    result = parse(tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr
    nodes = json.loads((tmp_path / "target" / "manifest.json").read_text())["nodes"]
    model_id = "model.stage2_v1.mart_daily_kpi"
    assert model_id in nodes, "일별 KPI가 dbt 모델로 등록되지 않았습니다"
    model = nodes[model_id]
    assert model["config"]["materialized"] == "stage2_fixture_table"
    assert set(model["depends_on"]["nodes"]) == {
        "model.stage2_v1.fct_sessions",
        "model.stage2_v1.fct_orders",
    }
    checks = {
        (node["test_metadata"]["name"], node["column_name"]): node["test_metadata"]["kwargs"]
        for node in nodes.values()
        if node["resource_type"] == "test" and node.get("attached_node") == model_id
    }
    assert checks["unique", None]["column_name"] == "(session_start_date, session_scope)"
    for column in ("session_start_date", "session_scope", "data_origin"):
        assert checks["not_null", column]
    assert checks["accepted_values", "session_scope"]["values"] == ["final", "all_states"]
    assert checks["accepted_values", "data_origin"]["values"] == ["real"]
