"""가짜 프로필의 오프라인 dbt parse와 V1 모델 선언을 검증한다."""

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
    assert set(models) == {"fct_events", *dimensions}
    model = models["fct_events"]
    assert model["database"] == "fixture_db"
    assert model["schema"] == "t2_a7f309"
    assert model["config"]["materialized"] == "stage2_fixture_table"

    (source,) = manifest["sources"].values()
    assert (source["database"], source["schema"], source["identifier"]) == (
        "fixture_db", "t2_a7f309", "fixture_events_01",
    )
    assert set(model["depends_on"]["nodes"]) == {
        source["unique_id"], *(models[name]["unique_id"] for name in dimensions),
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
    assert len(expressions) == len(expected_source_columns) + 4
    assert set(expressions) == {
        *(f"e.{column}" for column in expected_source_columns),
        "e.price_at_event", "d.date_key", "t.time_key", "a.attr_combo_sk",
    }
    left_joined = re.findall(r"^left join \{\{ ref\('([^']+)'\) \}\}", output_sql, re.MULTILINE)
    assert sorted(left_joined) == sorted(dimensions)
    staging_types = dict(_COLUMNS)
    assert expected_source_columns | {"brand"} <= staging_types.keys()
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
        if node["resource_type"] == "test" and node["attached_node"] == fact_id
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


@pytest.mark.parametrize("key", tuple(_VARS))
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
