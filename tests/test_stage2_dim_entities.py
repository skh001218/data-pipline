"""차원 등록, 관측 조합 키와 팩트의 이벤트 관측값을 오프라인에서 확인한다."""

import hashlib
import json
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest
from jinja2 import Environment, StrictUndefined

_PROJECT = Path(__file__).resolve().parents[1] / "dbt" / "stage2"


@pytest.mark.parametrize("name", ["dim_user", "dim_product", "dim_product_attr_combo"])
def test_entity_dimension_uses_current_staging(name):
    """현재 staging을 읽는 차원마다 독립된 신규 테이블을 선언한다."""
    model = _PROJECT / "models" / f"{name}.sql"
    assert model.is_file(), f"{name} 모델이 등록되지 않았습니다"
    sql = model.read_text(encoding="utf-8")
    assert "config(materialized='stage2_fixture_table')" in sql
    assert "source('stage2_run', 'silver_events')" in sql


@pytest.mark.parametrize(
    ("brand", "expected"),
    [
        (None, "440bc27823920afc498458c167e996a6a8a7e221644409b3bca45c68e9e0c15b"),
        ("unknown", "d9976e368a43736128c3ed2e836ee629e854bfa3f78467b21f0c561bce91c94f"),
    ],
)
def test_attr_combo_reference_digest(brand, expected):
    """결측과 원문 unknown의 합성 키 기대값을 별도 Python 계산으로 확인한다."""
    values = ("p-1", brand, "  한글  ")
    payload = json.dumps(values, ensure_ascii=False).encode("UTF-8")
    assert hashlib.sha256(payload).hexdigest() == expected


def test_attr_combo_macro_declares_ordered_hash_expression():
    """조합 키 매크로가 세 파생 SQL 식을 계약 순서로 전달하는지 확인한다."""
    macro_sql = (_PROJECT / "macros" / "stage2_attr_combo_key.sql").read_text(encoding="utf-8")
    macro = Environment().from_string(macro_sql).module.stage2_attr_combo_key
    expression = macro("s.product_id", "s.brand", "s.category_id")
    assert " ".join(expression.split()) == (
        "encode( sha256(convert_to("
        "jsonb_build_array(s.product_id, s.brand, s.category_id)::text, 'UTF8')), 'hex' )"
    )


def test_fct_events_preserves_nullable_observations_per_event(tmp_path):
    """같은 상품과 카테고리의 이벤트별 관측값과 기존 출력 계약을 대조한다."""
    env = Environment(undefined=StrictUndefined)
    nullable = env.from_string(
        (_PROJECT / "macros" / "stage2_derived_value.sql").read_text(encoding="utf-8")
    ).module.stage2_nullable
    sql = (_PROJECT / "models" / "fct_events.sql").read_text(encoding="utf-8")
    assert "stage2_attr_combo_key('e.product_id', 'e.brand', 'e.category_id')" in sql
    query = env.from_string(sql).render(
        config=lambda **_: "",
        source=lambda _name, table: table,
        ref=lambda model: model,
        stage2_nullable=nullable,
        # PostgreSQL 키 식은 별도로 검증하고 여기서는 같은 세 입력의 조인 값을 계산한다.
        stage2_attr_combo_key=lambda *columns: f"to_json(list_value({', '.join(columns)}))",
    )

    with duckdb.connect(":memory:", config={"temp_directory": str(tmp_path / "spill")}) as db:
        db.execute("set TimeZone = 'UTC'")
        result = db.execute(f"""
            with observations(minute, brand, category_code) as (
                values (1, ' old ', ' old.code '), (2, null, null), (3, '', ''),
                       (4, ?, ?), (5, 'new', 'new.code')
            ),
            silver_events as (
                select 'event-' || minute as source_event_id,
                       timestamptz '2019-10-01 00:00:00+00'
                           + minute * interval '1 minute' as event_ts_utc,
                       date '2019-10-01' as event_date, 's' as session_key, 'u' as user_id,
                       'p' as product_id, 'c' as category_id, brand, category_code,
                       'view' as event_type, 12.345678901234567890::decimal(38, 18) as price,
                       ['flag'] as quality_flags, 'real' as data_origin
                from observations
            ),
            dim_date(date, date_key) as (values (date '2019-10-01', 20191001)),
            dim_time(time_key) as (select * from range(1, 6)),
            dim_user(user_id) as (values ('u')),
            dim_product(product_id, brand) as (values ('p', 'new')),
            dim_category(category_id, category_code) as (values ('c', 'new.code')),
            dim_product_attr_combo(attr_combo_sk) as (
                values ('["p"," old ","c"]'), ('["p",null,"c"]'), ('["p","new","c"]')
            ),
            actual as ({query})
            select * from actual order by source_event_id
            """, [" \t\n", " \t\n"])
        columns = [column[0] for column in result.description]
        rows = result.fetchall()

    assert columns == [
        "source_event_id", "event_ts_utc", "event_date", "session_key", "user_id",
        "product_id", "category_id", "event_type", "price_at_event", "quality_flags",
        "data_origin", "date_key", "time_key", "attr_combo_sk", "brand", "category_code",
    ]
    assert rows == [
        (f"event-{minute}", datetime(2019, 10, 1, 0, minute, tzinfo=UTC), date(2019, 10, 1),
         "s", "u", "p", "c", "view", Decimal("12.345678901234567890"), ["flag"], "real",
         20191001, minute, combo, brand, code)
        for minute, (combo, brand, code) in enumerate([
            ('["p"," old ","c"]', " old ", " old.code "),
            ('["p",null,"c"]', None, None),
            ('["p",null,"c"]', None, None),
            ('["p",null,"c"]', None, None),
            ('["p","new","c"]', "new", "new.code"),
        ], start=1)
    ]
