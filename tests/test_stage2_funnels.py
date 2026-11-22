"""합성 이벤트로 일별 퍼널 모델 본문과 순서형 오류 검사를 실행한다."""

import json
from datetime import date

import duckdb
import pytest
from jinja2 import Environment, StrictUndefined

from test_stage2_dbt import _PROJECT, parse

_DAY = date(2019, 10, 1)
_MISSING = "__missing_category_id__"
_MODELS = ("mart_funnel_reach", "mart_funnel_ordered")


def _render(path):
    env = Environment(undefined=StrictUndefined)
    nullable = env.from_string(
        (_PROJECT / "macros" / "stage2_derived_value.sql").read_text(encoding="utf-8")
    ).module.stage2_nullable
    return env.from_string((_PROJECT / path).read_text(encoding="utf-8")).render(
        config=lambda **_: "", ref=lambda name: name, stage2_nullable=nullable,
    )


@pytest.fixture
def facts(tmp_path):
    """자정을 넘는 이벤트, 같은 시각, 결측 및 비실데이터를 메모리에 넣는다."""
    with duckdb.connect(":memory:", config={"temp_directory": str(tmp_path / "spill")}) as db:
        db.execute("""
            create table fct_sessions as
            select * from (values
                ('s1', date '2019-10-01', 'final', 'real'),
                ('s2', date '2019-10-01', 'open', 'real'),
                ('s3', date '2019-10-01', 'incomplete_at_boundary', 'real'),
                ('s4', date '2019-10-02', 'final', 'replay'),
                ('s5', date '2019-10-03', 'final', 'real')
            ) as s(session_key, session_start_date, session_status, data_origin)
        """)
        db.execute("""
            create table fct_events as
            select session_key, product_id, category_id, event_type, source_event_id, data_origin,
                   timestamp '2019-10-02' + seconds * interval '1 second' as event_ts_utc
            from (values
                ('s1', 'p1', '010', 'cart',     '01',  0, 'real'),
                ('s1', 'p1', '020', 'view',     '03',  1, 'real'),
                ('s1', 'p1', '010', 'view',     '02',  1, 'real'),
                ('s1', 'p1', '010', 'cart',     '04',  1, 'real'),
                ('s1', 'p1', '030', 'cart',     '05',  2, 'real'),
                ('s1', 'p1', '030', 'purchase', '06',  2, 'real'),
                ('s1', 'p1', '030', 'purchase', '07',  3, 'real'),
                ('s1', 'p2', '010', 'view',     '08',  1, 'real'),
                ('s1', 'p2', '010', 'cart',     '09',  1, 'real'),
                ('s1', 'p2', '010', 'purchase', '10',  3, 'real'),
                ('s1', 'p3', '010', 'view',     '11',  1, 'real'),
                ('s1', 'p3', '010', 'cart',     '12',  2, 'real'),
                ('s1', 'p3', '010', 'purchase', '13',  2, 'real'),
                ('s1', 'p3', '010', 'purchase', '14',  4, 'fault_test'),
                ('s2', 'p4', '040', 'purchase', '15',  3, 'real'),
                ('s2', 'p5', '010', 'cart',     '16',  2, 'real'),
                ('s3', 'p6', '  ',  'view',     '17',  1, 'real'),
                ('s3', 'p6', null,  'cart',     '18',  2, 'real'),
                ('s3', 'p6', '',    'purchase', '19',  3, 'real'),
                ('s4', 'p7', '050', 'view',     '20',  1, 'real'),
                ('s5', 'p8', '060', 'view',     '21',  1, 'replay'),
                ('s2', 'p5', '010', 'purchase', '22',  3, 'real')
            ) as e(session_key, product_id, category_id, event_type, source_event_id, seconds, data_origin)
        """)
        yield db


@pytest.mark.parametrize(
    ("model", "counts", "expected"),
    [
        (
            "mart_funnel_reach",
            "view_sessions, cart_sessions, purchase_sessions, cart_per_view_rate, "
            "purchase_per_cart_rate, view_purchase_sessions, view_session_purchase_rate",
            {
                ("010", "all_states"): (1, 2, 2, 2, 1, 1, 1),
                ("010", "final"): (1, 1, 1, 1, 1, 1, 1),
                ("020", "all_states"): (1, 0, 0, 0, None, 0, 0),
                ("020", "final"): (1, 0, 0, 0, None, 0, 0),
                ("030", "all_states"): (0, 1, 1, None, 1, 0, None),
                ("030", "final"): (0, 1, 1, None, 1, 0, None),
                ("040", "all_states"): (0, 0, 1, None, None, 0, None),
                ("040", "final"): (0, 0, 0, None, None, 0, None),
                (_MISSING, "all_states"): (1, 1, 1, 1, 1, 1, 1),
                (_MISSING, "final"): (0, 0, 0, None, None, 0, None),
            },
        ),
        (
            "mart_funnel_ordered",
            "view_reach, cart_reach, purchase_reach, cart_per_view_rate, purchase_per_cart_rate",
            {
                ("010", "all_states"): (3, 2, 1, pytest.approx(2 / 3), 0.5),
                ("010", "final"): (3, 2, 1, pytest.approx(2 / 3), 0.5),
                ("020", "all_states"): (0, 0, 0, None, None),
                ("020", "final"): (0, 0, 0, None, None),
                ("030", "all_states"): (0, 0, 0, None, None),
                ("030", "final"): (0, 0, 0, None, None),
                ("040", "all_states"): (0, 0, 0, None, None),
                ("040", "final"): (0, 0, 0, None, None),
                (_MISSING, "all_states"): (1, 1, 1, 1, 1),
                (_MISSING, "final"): (0, 0, 0, None, None),
            },
        ),
    ],
)
def test_daily_funnel_rows(facts, model, counts, expected):
    """날짜·카테고리·범위 키와 도달 수 및 분모가 없는 비율을 확인한다."""
    query = _render(f"models/{model}.sql")
    result = facts.execute(f"""
        select session_start_date, category_key, session_scope, category_id_missing,
               metrics_rule_version, data_origin, {counts}
        from ({query}) as actual
    """).fetchall()
    assert len(result) == len(expected)
    assert {
        (day, key, scope, missing, version, origin): tuple(values)
        for day, key, scope, missing, version, origin, *values in result
    } == {
        (_DAY, key, scope, key == _MISSING, "v1", "real"): values
        for (key, scope), values in expected.items()
    }

    facts.execute("delete from fct_events")
    assert facts.execute(query).fetchall() == []


def test_ordered_monotonic_check_detects_each_inversion(facts):
    """순서형 퍼널의 두 경계 위반을 오류 행으로 반환하는지 확인한다."""
    query = _render("tests/mart_funnel_ordered_monotonic.sql")
    facts.execute(f"create table mart_funnel_ordered as {_render('models/mart_funnel_ordered.sql')}")
    assert facts.execute(query).fetchall() == []

    facts.execute("""
        update mart_funnel_ordered
        set cart_reach = 4
        where category_key = '010' and session_scope = 'final'
    """)
    facts.execute("""
        update mart_funnel_ordered
        set purchase_reach = 2
        where category_key = '__missing_category_id__' and session_scope = 'all_states'
    """)
    assert len(facts.execute(query).fetchall()) == 2


def test_funnel_contract_in_dbt_manifest(tmp_path):
    """연결을 차단한 parse에서 퍼널 의존, 키, 출처와 순서 오류 검사를 확인한다."""
    result = parse(tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr
    nodes = json.loads((tmp_path / "target" / "manifest.json").read_text())["nodes"]

    for model in _MODELS:
        model_id = f"model.stage2_v1.{model}"
        assert nodes[model_id]["config"]["materialized"] == "stage2_fixture_table"
        assert set(nodes[model_id]["depends_on"]["nodes"]) == {
            "model.stage2_v1.fct_events", "model.stage2_v1.fct_sessions",
        }
        checks = {
            (node["test_metadata"]["name"], node["column_name"]): node["test_metadata"]["kwargs"]
            for node in nodes.values() if node.get("attached_node") == model_id
        }
        assert {
            ("not_null", column)
            for column in ("session_start_date", "category_key", "session_scope", "data_origin")
        } <= checks.keys()
        [grain] = [kwargs for (name, _), kwargs in checks.items() if name == "unique"]
        assert grain["column_name"] == "(session_start_date, category_key, session_scope)"
        assert checks[("accepted_values", "data_origin")]["values"] == ["real"]
        assert checks[("accepted_values", "session_scope")]["values"] == ["final", "all_states"]

    check = nodes["test.stage2_v1.mart_funnel_ordered_monotonic"]
    assert check["depends_on"]["nodes"] == ["model.stage2_v1.mart_funnel_ordered"]
    assert check["config"]["severity"] == "error"
