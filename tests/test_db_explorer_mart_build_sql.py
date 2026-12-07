import ast
from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

import pytest

from db_explorer.mart_build_sql import (
    BuildSqlArtifacts,
    PublicationHead,
    build_sql_receipt,
    published_build_sql,
)
from generalization.source_v2.daily_aggregate import generate_daily_aggregate
from generalization.source_v2.daily_aggregate_candidate import prepare_daily_aggregate
from nl_mart.custom_sql import DEFINITIONS, SqlDraft, check_draft, pin


ROOT = Path(__file__).resolve().parents[1]
MODEL_CONFIG = (ROOT / "src/generalization/b5_batch_runtime_config.json").read_bytes()
B5 = PublicationHead("batch", "binding", "daily_event_totals", "generation", "version", "aggregate",
                     "v21.6/b5-backend-80afe22588e0-runtime-1")
CUSTOM = PublicationHead("batch", "synthetic_l4", "monthly_paid_orders", "generation", "version",
                         "custom", "scripted-l4/1")
WHERE = (b"occurred_at >= '2026-11-01 00:00:00' AND occurred_at < '2026-12-01 00:00:00' "
         b"AND status = 'paid'")
ORDER_WHERE = WHERE.replace(b"occurred_at", b"o.occurred_at").replace(b"status", b"o.status")
PRIMARY = (
    b"SELECT '2026-11' AS month, SUM(o.amount_minor) AS revenue, "
    b"COUNT(DISTINCT o.customer_id) AS unique_customers, COUNT(o.order_id) AS order_count, "
    b"COUNT(DISTINCT o.customer_id) * 1.0 / COUNT(o.order_id) AS unique_share FROM orders AS o "
    b"JOIN orders AS k ON o.order_id = k.order_id WHERE " + ORDER_WHERE + b";\r\n"
)
CROSS = (
    b"WITH unused AS (SELECT tag AS tag FROM order_tags), "
    b"buyers AS (SELECT customer_id AS buyer, SUM(amount_minor) AS amount, COUNT(order_id) AS orders_n "
    b"FROM orders WHERE " + WHERE + b" GROUP BY customer_id) "
    b"SELECT '2026-11' AS month, SUM(amount) AS revenue, COUNT(buyer) AS unique_customers, "
    b"SUM(orders_n) AS order_count, COUNT(buyer) * 1.0 / SUM(orders_n) AS unique_share FROM buyers"
)


def _sha(raw):
    return sha256(raw).hexdigest()


def _read(head, artifacts, **overrides):
    defaults = {
        "artifacts": artifacts,
        "config_sha256": _sha(artifacts.config),
        "receipt_sha256": build_sql_receipt(head, artifacts),
    }
    return published_build_sql(head, **(defaults | overrides))


def _custom():
    evidence = check_draft(SqlDraft("Monthly paid orders", PRIMARY, CROSS, DEFINITIONS))
    approved = pin(evidence, ("synthetic-channel", "reviewer"))
    return BuildSqlArtifacts(approved.settings_json.encode(), "sqlite", "full", PRIMARY,
                             cross_sql=CROSS), approved.mart["sql_sha256"]


def _regenerate_sqlite(config, revision):
    assert revision == B5.adapter_revision
    return generate_daily_aggregate(json.loads(config), B5.mart_id).sql.encode()


def _compiled_model(run_id):
    # Substitute the exact model body's source and run references locally. This
    # fixture checks the deployed model's clauses without running dbt or Postgres.
    template = (ROOT / "dbt/b5_data_path/models/daily_event_totals.sql").read_text()
    _, start, body = template.partition("\nwith run as")
    assert start and body.count("{{ run_id }}") == 1
    return (start + body).replace(
        "{{ source('silver', 'b5_data_path_runs') }}", '"elp_b5_runtime"."silver"."b5_data_path_runs"'
    ).replace(
        "{{ source('silver', 'events_common') }}", '"elp_b5_runtime"."silver"."events_common"'
    ).replace("{{ run_id }}", run_id).encode()


def _daily_source_sql():
    # Read the executed constant without loading the Iceberg worker stack.
    runtime = ast.parse((ROOT / "src/generalization/b5_batch_daily_close.py").read_text())
    for node in runtime.body:
        if isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == "SOURCE_GOLD" for target in node.targets
        ):
            return ast.literal_eval(node.value).encode()
    pytest.fail("B5 daily source SQL is missing")


def test_b5_sqlite_shows_executed_query_and_does_not_turn_scoped_input_into_where(monkeypatch):
    observed = []
    connect = sqlite3.connect

    class RecordedConnection(sqlite3.Connection):
        def execute(self, sql, *args):
            if sql.startswith("-- Synthetic SQLite"):
                observed.append(sql.encode())
            return super().execute(sql, *args)

    def in_memory(database):
        assert database == ":memory:"
        return connect(database, factory=RecordedConnection)

    monkeypatch.setattr(sqlite3, "connect", in_memory)
    events = (("event-1", "2026-11-01T00:00:00Z", 17), ("event-2", "2026-11-02T00:00:00Z", 29))
    config = json.loads(MODEL_CONFIG)
    assert prepare_daily_aggregate(config, B5.mart_id, events[:1]).rows == (("2026-11-01", 1, 17),)
    assert prepare_daily_aggregate(config, B5.mart_id, events).rows == (("2026-11-01", 1, 17), ("2026-11-02", 1, 29))
    incremental, full = observed
    artifacts = BuildSqlArtifacts(MODEL_CONFIG, "sqlite", "incremental", full, incremental,
                                  affected_days=("2026-11-01",))
    result = _read(B5, artifacts, regenerate=lambda config, revision: (_regenerate_sqlite(config, revision),) * 2)

    assert result["status"] == "ok"
    assert result["config"].encode() == MODEL_CONFIG
    assert result["full"]["sql"].encode() == full
    assert result["incremental"]["sql_sha256"] == _sha(incremental)
    assert result["incremental"]["affected_days"] == ["2026-11-01"]
    assert result["full"]["summary"] == result["incremental"]["summary"] == {
        "sources": ['temp."synthetic_aggregate_events"'], "joins": [], "conditions": [],
        "group_by": [{"scope": None, "expression": 'date("event_ts_utc")'}],
        "measures": [{"scope": None, "name": "event_count", "expression": "count(*)"},
                     {"scope": None, "name": "amount_minor_sum", "expression": 'sum("amount_minor")'}],
    }


@pytest.mark.parametrize("include_full", [False, True])
def test_b5_postgres_distinguishes_actual_incremental_model_and_full_source_query(include_full):
    run_id = "a123"
    compiled = _compiled_model(run_id)
    executed = b'create table "t2_b5_data_convergence"."daily_a123" as\n' + compiled
    full = _daily_source_sql() if include_full else None
    artifacts = BuildSqlArtifacts(MODEL_CONFIG, "postgresql", "incremental", full, executed,
                                  affected_days=("2026-11-01", "2026-11-02"))

    def regenerate(config, revision):
        assert config == MODEL_CONFIG and revision == B5.adapter_revision
        return full, b'create table "t2_b5_data_convergence"."daily_a123" as\n' + _compiled_model(run_id)

    result = _read(B5, artifacts, regenerate=regenerate)
    incremental = result["incremental"]
    assert incremental["sql"].encode() == executed
    assert incremental["sql_sha256"] == _sha(executed)
    assert incremental["affected_days"] == ["2026-11-01", "2026-11-02"]
    summary = incremental["summary"]
    assert summary["sources"] == ['"elp_b5_runtime"."silver"."b5_data_path_runs"',
                                  '"elp_b5_runtime"."silver"."events_common"']
    assert summary["joins"] == [
        {"scope": "affected", "type": "INNER", "relation": "run", "condition": "current.run_id = run.run_id"},
        {"scope": None, "type": "INNER", "relation": "events", "condition": "e.run_id = run.run_id"},
        {"scope": None, "type": "INNER", "relation": "affected", "condition": "a.event_day = e.event_day"},
    ]
    assert [condition["scope"] for condition in summary["conditions"]] == ["run", "events", "affected"]
    assert "previous.event_id = current.event_id" in summary["conditions"][2]["expression"]
    assert [entry["expression"] for entry in summary["group_by"]] == [
        "e.event_day", "run.config_sha256", "run.run_id",
    ]
    if include_full:
        assert result["status"] == "ok"
        assert result["full"]["sql"].encode() == full
        assert result["full"]["summary"]["sources"] == ["b2.app_events"]
        assert result["full"]["summary"]["group_by"] == [
            {"scope": None, "expression": "(created_at AT TIME ZONE 'UTC')::date::text"}
        ]
    else:
        assert result["status"] == "missing"
        assert result["reason"] == "full_sql_not_recorded"
        assert result["full"] == {"status": "missing", "reason": "full_sql_not_recorded"}


def test_custom_approved_bytes_and_cross_validation_with_cte_lineage():
    artifacts, approved_digest = _custom()
    result = _read(CUSTOM, artifacts, approved_sql_sha256=approved_digest)

    assert result["kind"] == "approved_sql"
    assert result["status"] == "ok"
    assert result["full"]["sql"].encode() == PRIMARY
    assert result["full"]["sql_sha256"] == approved_digest == _sha(PRIMARY)
    summary = result["full"]["summary"]
    assert summary["sources"] == ["orders"]
    assert summary["joins"] == [
        {"scope": None, "type": "INNER", "relation": "orders", "condition": "o.order_id = k.order_id"}
    ]
    assert summary["conditions"] == [{"scope": None, "expression": ORDER_WHERE.decode()}]
    assert summary["group_by"] == []
    assert [(item["name"], item["expression"]) for item in summary["measures"]] == [
        ("revenue", "SUM(o.amount_minor)"), ("unique_customers", "COUNT(DISTINCT o.customer_id)"),
        ("order_count", "COUNT(o.order_id)"),
        ("unique_share", "COUNT(DISTINCT o.customer_id) * 1.0 / COUNT(o.order_id)"),
    ]
    cross = result["cross_validation"]
    assert cross["sql"].encode() == CROSS
    assert cross["sql_sha256"] == _sha(CROSS)
    assert cross["summary"]["sources"] == ["orders"]
    assert cross["summary"]["group_by"] == [{"scope": "buyers", "expression": "customer_id"}]


def test_custom_pin_and_sample_cannot_substitute_for_execution_receipt():
    artifacts, digest = _custom()
    assert published_build_sql(None, artifacts=artifacts, approved_sql_sha256=digest) == {
        "status": "missing", "reason": "unpublished",
    }
    assert _read(CUSTOM, artifacts, receipt_sha256=None, approved_sql_sha256=digest) == {
        "status": "missing", "reason": "execution_receipt_missing",
    }


@pytest.mark.parametrize("field", [
    "connection_id", "binding_id", "mart_id", "published_generation",
    "published_version", "operation", "adapter_revision",
])
def test_receipt_cannot_be_replayed_for_another_head(field):
    artifacts = BuildSqlArtifacts(MODEL_CONFIG, "sqlite", "full", _regenerate_sqlite(MODEL_CONFIG, B5.adapter_revision))
    result = _read(replace(B5, **{field: "different"}), artifacts,
                   receipt_sha256=build_sql_receipt(B5, artifacts))
    assert result == {"status": "missing", "reason": "execution_receipt_mismatch"}


def test_exact_bytes_and_approval_are_checked_independently():
    artifacts, digest = _custom()
    changed_primary = replace(artifacts, full_sql=PRIMARY.rstrip())
    changed_cross = replace(artifacts, cross_sql=CROSS + b"\n")
    receipt = build_sql_receipt(CUSTOM, artifacts)
    for changed in (changed_primary, changed_cross, replace(artifacts, cross_sql=None)):
        assert _read(CUSTOM, changed, receipt_sha256=receipt, approved_sql_sha256=digest) == {
            "status": "missing", "reason": "execution_receipt_mismatch",
        }
    assert _read(CUSTOM, changed_primary, approved_sql_sha256=digest) == {
        "status": "missing", "reason": "approved_sql_digest_mismatch",
    }
    assert _read(CUSTOM, artifacts, config_sha256="0" * 64, approved_sql_sha256=digest) == {
        "status": "missing", "reason": "config_digest_mismatch",
    }
    assert _read(CUSTOM, replace(artifacts, cross_sql=None), approved_sql_sha256=digest)["cross_validation"] is None


def test_operator_requires_same_engine_output_including_whitespace():
    full = _regenerate_sqlite(MODEL_CONFIG, B5.adapter_revision)
    artifacts = BuildSqlArtifacts(MODEL_CONFIG, "sqlite", "full", full)
    assert _read(B5, artifacts) == {"status": "missing", "reason": "operator_regeneration_missing"}
    assert _read(B5, artifacts, regenerate=lambda *_: (full.rstrip(), None)) == {
        "status": "missing", "reason": "operator_regeneration_mismatch",
    }


@pytest.mark.parametrize("change", [
    lambda raw: raw.replace(b"b2.app_events", b"fake.events"),
    lambda raw: raw.replace(b"a.event_day = e.event_day", b"a.event_day = e.run_id"),
    lambda raw: raw + b"\nSELECT 1;",
])
def test_unsupported_postgres_shape_cannot_emit_a_fabricated_summary(change):
    incremental = change(_compiled_model("a123"))
    artifacts = BuildSqlArtifacts(MODEL_CONFIG, "postgresql", "incremental", incremental_sql=incremental)
    assert _read(B5, artifacts, regenerate=lambda *_: (None, incremental)) == {
        "status": "missing", "reason": "sql_summary_unavailable",
    }


def test_unrecognized_custom_sql_cannot_emit_a_fabricated_summary():
    unsupported = PRIMARY.replace(b"JOIN orders", b"LEFT JOIN orders")
    artifacts = BuildSqlArtifacts(b"{}", "sqlite", "full", unsupported)
    assert _read(CUSTOM, artifacts, approved_sql_sha256=_sha(unsupported)) == {
        "status": "missing", "reason": "sql_summary_unavailable",
    }


@pytest.mark.parametrize("days", [("2026-02-29",), ("2026-11-01",) * 2, ("2026-11-02", "2026-11-01")])
def test_incremental_days_must_be_canonical(days):
    artifacts = BuildSqlArtifacts(MODEL_CONFIG, "postgresql", "incremental",
                                  incremental_sql=_compiled_model("a123"), affected_days=days)
    with pytest.raises(ValueError, match="affected days"):
        build_sql_receipt(B5, artifacts)
