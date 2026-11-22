"""날짜·분·카테고리 차원의 선언과 공용 결측 SQL 생성을 검증한다."""

import json

from jinja2 import Environment, StrictUndefined

from test_stage2_dbt import _PROJECT, parse


def test_nullable_macro_generates_whitespace_check_and_preserves_expression():
    """탭과 개행을 포함하는 공백 검사를 생성하고 정상 값에는 원식을 반환한다."""
    macro_file = _PROJECT / "macros" / "stage2_derived_value.sql"
    module = Environment(undefined=StrictUndefined).from_string(
        macro_file.read_text(encoding="utf-8")
    ).module

    sql = " ".join(module.stage2_nullable("s.brand").split())

    assert sql == "case when (s.brand) ~ '^[[:space:]]*$' then null else s.brand end"


def test_calendar_category_models_declare_sources_columns_and_grain(tmp_path):
    """연결을 차단한 parse에서 세 모델의 입력, 출력 컬럼과 키 검사를 확인한다."""
    result = parse(tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr

    manifest = json.loads((tmp_path / "target" / "manifest.json").read_text())
    contracts = {
        "dim_date": (
            "date_key", "date", "year", "month", "day", "isodow", "is_weekend",
        ),
        "dim_time": ("time_key", "hour", "minute"),
        "dim_category": (
            "category_id", "category_code", "category_code_missing",
            "level1", "level2", "level3",
        ),
    }
    models = {
        node["name"]: node
        for node in manifest["nodes"].values() if node["resource_type"] == "model"
    }
    assert set(contracts) <= models.keys()

    source_id = "source.stage2_v1.stage2_run.silver_events"
    for name, columns in contracts.items():
        model = models[name]
        assert model["config"]["materialized"] == "stage2_fixture_table"
        assert model["schema"] == "t2_a7f309"
        assert model["depends_on"]["nodes"] == ([] if name == "dim_time" else [source_id])
        assert set(model["columns"]) == set(columns)
        checks = {
            (node["test_metadata"]["name"], node["column_name"])
            for node in manifest["nodes"].values()
            if node["resource_type"] == "test" and node.get("attached_node") == model["unique_id"]
        }
        assert checks >= {("unique", columns[0]), ("not_null", columns[0])}

    assert (
        "macro.stage2_v1.stage2_nullable"
        in models["dim_category"]["depends_on"]["macros"]
    )
