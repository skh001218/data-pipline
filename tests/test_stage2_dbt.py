"""가짜 프로필의 오프라인 dbt parse와 후보 스타 스키마 선언을 검증한다."""

import json
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from ingest.pg_load import _COLUMNS

_PROJECT = Path(__file__).resolve().parents[1] / "dbt" / "stage2"
_VARS = {
    "stage2_run_id": "fixture-01",
    "stage2_source_schema": "t2_a7f309",
    "stage2_source_table": "fixture_events_01",
    "stage2_processed_date": "2019-10-01",
    "stage2_range_end_date": "2019-10-01",
}
_PARSE = """
from dbt.adapters.postgres.connections import PostgresConnectionManager
from dbt.cli.main import cli

def reject_connection(cls, connection):
    raise AssertionError("offline dbt parse attempted a PostgreSQL connection")

PostgresConnectionManager.open = classmethod(reject_connection)
cli()
"""


def parse(tmp_path, *, variables=None, schema="t2_a7f309"):
    """PostgreSQL 연결을 차단하고 scratch에만 parse 산출물을 만든다."""
    (tmp_path / "profiles.yml").write_text(
        "fixture_profile:\n"
        "  outputs:\n"
        "    fixture:\n"
        "      type: postgres\n"
        "      host: fixture.invalid\n"
        "      port: 5432\n"
        "      user: fixture_role\n"
        "      password: fixture_only\n"
        "      dbname: fixture_db\n"
        f"      schema: {json.dumps(schema)}\n",
        encoding="utf-8",
    )
    return subprocess.run(
        [
            sys.executable, "-B", "-c", _PARSE, "parse", "--no-partial-parse",
            "--project-dir", str(_PROJECT), "--profiles-dir", str(tmp_path),
            "--log-path", str(tmp_path / "logs"),
            "--target-path", str(tmp_path / "target"), "--target", "fixture",
            "--vars", json.dumps(_VARS if variables is None else variables),
        ],
        env={
            "DBT_STAGE2_PROFILE": "fixture_profile",
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            "LANG": "C.UTF-8",
            "TMPDIR": os.environ.get("TMPDIR", str(tmp_path)),
        },
        capture_output=True,
        text=True,
        timeout=45,
        check=False,
    )


def test_parse_links_run_staging_to_fixture_model(tmp_path):
    result = parse(tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr

    manifest = json.loads((tmp_path / "target" / "manifest.json").read_text())
    models = {
        node["name"]: node for node in manifest["nodes"].values()
        if node["resource_type"] == "model"
    }
    dimensions = {
        "dim_date", "dim_time", "dim_user", "dim_product", "dim_category",
        "dim_product_attr_combo",
    }
    facts_and_index = {
        "fct_events", "fct_sessions", "fct_orders", "fct_order_items", "session_index",
    }
    marts = {"mart_daily_kpi", "mart_funnel_reach", "mart_funnel_ordered"}
    assert set(models) == facts_and_index | dimensions | marts
    for name in facts_and_index | marts:
        assert models[name]["config"]["materialized"] == "stage2_fixture_table"
    for name in ("fct_orders", "fct_order_items"):
        assert set(models[name]["depends_on"]["nodes"]) == {
            models["fct_events"]["unique_id"], models["fct_sessions"]["unique_id"],
        }
    model = models["fct_events"]
    assert model["database"] == "fixture_db"
    assert model["schema"] == "t2_a7f309"
    assert model["config"]["materialized"] == "stage2_fixture_table"

    sources = manifest["sources"]
    source_prefix = "source.stage2_v1.stage2_run"
    assert set(sources) == {
        f"{source_prefix}.silver_events", f"{source_prefix}.session_index_previous",
    }
    silver_source = sources[f"{source_prefix}.silver_events"]
    previous_source = sources[f"{source_prefix}.session_index_previous"]
    assert (silver_source["database"], silver_source["schema"], silver_source["identifier"]) == (
        "fixture_db", "t2_a7f309", "fixture_events_01",
    )
    assert (previous_source["database"], previous_source["schema"], previous_source["identifier"]) == (
        "fixture_db", "t2_a7f309", "session_index_previous",
    )
    assert set(model["depends_on"]["nodes"]) == {
        silver_source["unique_id"], *(models[name]["unique_id"] for name in dimensions),
    }

    staging_sql, output_sql = model["raw_code"].split("\nfrom events as e\n", 1)
    staging_projection, staging_source = staging_sql.split("    from ", 1)
    source_sql, output_projection = staging_source.split("\n)\n", 1)
    assert source_sql == "{{ source('stage2_run', 'silver_events') }} as s"
    assert "        s.price as price_at_event,\n" in staging_projection
    expected_source_columns = {
        "source_event_id", "event_ts_utc", "event_date", "session_key", "user_id",
        "product_id", "category_id", "event_type", "quality_flags", "data_origin",
    }
    projection = output_projection.split("\nselect\n", 1)[1]
    expressions = [expression.strip() for expression in projection.split(",")]
    assert expressions[-2:] == ["e.brand", "e.category_code"]
    assert expressions[:-2] == [
        "e.source_event_id", "e.event_ts_utc", "e.event_date", "e.session_key",
        "e.user_id", "e.product_id", "e.category_id", "e.event_type",
        "e.price_at_event", "e.quality_flags", "e.data_origin",
        "d.date_key", "t.time_key", "a.attr_combo_sk",
    ]
    for column in ("brand", "category_code"):
        assert f"{{{{ stage2_nullable('s.{column}') }}}} as {column}" in staging_projection
        metadata = model["columns"][column]
        assert "NULL" in metadata["description"]
        assert not metadata["constraints"]
    left_joined = re.findall(r"^left join \{\{ ref\('([^']+)'\) \}\}", output_sql, re.MULTILINE)
    assert sorted(left_joined) == sorted(dimensions)
    staging_types = dict(_COLUMNS)
    assert expected_source_columns <= staging_types.keys()
    assert staging_types["brand"] == staging_types["category_code"] == "TEXT"
    assert staging_types["price_raw"] == "TEXT"
    assert staging_types["price"] == "NUMERIC"


def test_declares_minimal_fact_checks_and_create_only_materialization(tmp_path):
    result = parse(tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr

    manifest = json.loads((tmp_path / "target" / "manifest.json").read_text())
    fact_id = "model.stage2_v1.fct_events"
    checks = {
        (node["test_metadata"]["name"], node["column_name"]): node
        for node in manifest["nodes"].values()
        if node["resource_type"] == "test" and node.get("attached_node") == fact_id
    }
    relationships = {
        "date_key": "dim_date",
        "time_key": "dim_time",
        "user_id": "dim_user",
        "product_id": "dim_product",
        "category_id": "dim_category",
        "attr_combo_sk": "dim_product_attr_combo",
    }
    assert set(checks) == {
        ("unique", "source_event_id"),
        ("not_null", "source_event_id"),
        ("not_null", "data_origin"),
        ("accepted_values", "data_origin"),
        ("not_null", "date_key"),
        ("not_null", "time_key"),
        ("not_null", "attr_combo_sk"),
        *(("relationships", column) for column in relationships),
    }
    for column, parent in relationships.items():
        check = checks[("relationships", column)]
        assert set(check["depends_on"]["nodes"]) == {fact_id, f"model.stage2_v1.{parent}"}
        assert check["test_metadata"]["kwargs"]["field"] == column
    assert checks[("accepted_values", "data_origin")]["test_metadata"]["kwargs"][
        "values"
    ] == ["real"]
    macro = next(
        macro for macro in manifest["macros"].values()
        if macro["name"] == "materialization_stage2_fixture_table_postgres"
    )
    sql = macro["macro_sql"].lower()
    assert "create table {{ target_relation }} as" in sql
    assert not re.search(r"\b(drop|truncate|rename|replace|delete)\b|if not exists", sql)


def test_declares_order_fact_keys_and_origins(tmp_path):
    """주문 두 모델의 키·출처 검사와 상품 복합 그레인 선언을 확인한다."""
    result = parse(tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr

    manifest = json.loads((tmp_path / "target" / "manifest.json").read_text())
    contracts = {
        "fct_orders": {
            ("session_key", "fct_sessions", "session_key"),
            ("user_id", "dim_user", "user_id"),
            ("session_start_date", "dim_date", "date"),
        },
        "fct_order_items": {
            ("session_key", "fct_sessions", "session_key"),
            ("session_key", "fct_orders", "session_key"),
            ("product_id", "dim_product", "product_id"),
            ("session_start_date", "dim_date", "date"),
        },
    }
    for model, expected_relationships in contracts.items():
        model_id = f"model.stage2_v1.{model}"
        checks = [
            node for node in manifest["nodes"].values()
            if node["resource_type"] == "test" and node.get("attached_node") == model_id
        ]
        relationships = set()
        required = set()
        for check in checks:
            metadata = check["test_metadata"]
            column = check["column_name"]
            if metadata["name"] == "relationships":
                parent, = set(check["depends_on"]["nodes"]) - {model_id}
                relationships.add((column, parent.split(".")[-1], metadata["kwargs"]["field"]))
            if metadata["name"] == "not_null":
                required.add(column)
        assert relationships == expected_relationships
        assert required >= {"data_origin", *(column for column, _, _ in expected_relationships)}
        [origin] = [check for check in checks if check["test_metadata"]["name"] == "accepted_values"]
        assert origin["column_name"] == "data_origin"
        assert origin["test_metadata"]["kwargs"]["values"] == ["real"]
        if model == "fct_orders":
            [unique] = [check for check in checks if check["test_metadata"]["name"] == "unique"]
            assert unique["column_name"] == "session_key"

    grain = manifest["nodes"]["test.stage2_v1.fct_order_items_grain"]
    assert grain["depends_on"]["nodes"] == ["model.stage2_v1.fct_order_items"]
    assert "group by session_key, product_id" in grain["raw_code"]
    assert "having count(*) > 1" in grain["raw_code"]


@pytest.mark.parametrize("key", ("stage2_run_id", "stage2_source_schema", "stage2_source_table"))
def test_missing_run_or_source_is_rejected(tmp_path, key):
    result = parse(tmp_path, variables={k: v for k, v in _VARS.items() if k != key})

    assert result.returncode != 0, result.stdout + result.stderr
    assert key in result.stdout + result.stderr


@pytest.mark.parametrize("schema", ["core", "marts", "ops", "lab", "s2_stg", "cand_fixture-01", "t2_"])
def test_non_fixture_target_is_rejected(tmp_path, schema):
    result = parse(tmp_path, schema=schema)

    assert result.returncode != 0, result.stdout + result.stderr
    assert "t2_" in result.stdout + result.stderr


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("stage2_run_id", ""),
        ("stage2_source_schema", "s2_stg"),
        ("stage2_source_schema", "t2_"),
        ("stage2_source_table", "events\x00"),
        ("stage2_source_table", "x" * 64),
    ],
)
def test_invalid_run_or_staging_identifiers_are_rejected(tmp_path, key, value):
    result = parse(tmp_path, variables={**_VARS, key: value})

    assert result.returncode != 0, result.stdout + result.stderr
    assert key in result.stdout + result.stderr
