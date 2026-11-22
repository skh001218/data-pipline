"""차원 등록과 합성 관측 조합의 키 계약을 오프라인에서 확인한다."""

import hashlib
import json
from pathlib import Path

import pytest
from jinja2 import Environment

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
