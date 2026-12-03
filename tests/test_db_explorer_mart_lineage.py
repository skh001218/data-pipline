from hashlib import sha256
import json
from pathlib import Path
import re

import pytest

from db_explorer.mart_artifacts import MartArtifactProvider
from db_explorer.mart_lineage import derive_mart_lineage
from db_explorer.targets import TargetRegistry


ROOT = Path(__file__).resolve().parents[1]
B5_RUNTIME = ROOT / "src/generalization/b5_batch_runtime.py"
B5_MODEL = B5_RUNTIME.with_name("b5_batch_runtime_config.json")
B4_SOURCE = ROOT / "tests/fixtures/b4_ac_b09_followup/event_time.yaml"
STAGES = ["bronze_lineage_missing", "silver_lineage_missing"]


def _source(source_id, tables, **fields):
    return {
        "contract_version": 2,
        "source_id": source_id,
        "connection": {"kind": "postgres", "secret_ref": "FIXTURE_UNUSED", "read_from": "replica_or_cdc"},
        "tables": tables,
    } | fields


def _row(raw, **fields):
    return {
        "source_id": "shop", "source_table": "store.events", "mart_id": "daily", "operation": "aggregate",
        "source_config_sha256": sha256(raw).hexdigest(),
    } | fields


def _bytes(config):
    return json.dumps(config).encode()


def _lineage(config, **fields):
    raw = _bytes(config)
    return derive_mart_lineage(_row(raw, **fields), source_config=raw)


@pytest.fixture
def source():
    event = {"role": "event_stream", "capture": "cdc", "key": "event_id", "time": "event_time"}
    dimension = {"role": "dimension", "capture": "cdc", "key": "product_id"}
    return _source("shop", {"store.events": event, "store.products": dimension,
                            "warehouse.products": dimension}, relationships=[
        "store.events.product_id -> store.products.product_id",
        "store.events.backup_id -> warehouse.products.product_id",
    ], marts=[
        {"name": "daily", "op": "aggregate", "grains": ["day"],
         "measures": ["store.events.amount"], "by": ["store.products.category"]},
        {"name": "warehouse_daily", "op": "aggregate", "grains": ["day"],
         "measures": ["warehouse.products.product_id"]},
    ])


def test_repo_b5_model_and_installation_artifact_provider(tmp_path):
    # The source.json shape comes from the repository's offline B5 ctl fixture setup.
    source_bytes = _bytes(_source("rees46", {
        "b2.app_events": {"role": "event_stream", "key": "event_id", "time": "created_at",
                          "capture": "incremental", "overlap_minutes": 15},
        "unrelated.events": {"role": "event_stream", "key": "event_id", "time": "created_at",
                             "capture": "cdc"},
    }))
    model_bytes = B5_MODEL.read_bytes()
    runtime = B5_RUNTIME.read_text()
    pin = re.search(r'^CONFIG_SHA256 = "([a-f0-9]{64})"$', runtime, re.MULTILINE)[1]
    revision = re.search(r'^REVISION = "([^"]+)"$', runtime, re.MULTILINE)[1]
    assert sha256(model_bytes).hexdigest() == pin
    (tmp_path / "source.json").write_bytes(source_bytes)
    (tmp_path / "model.json").write_bytes(model_bytes)
    registry = TargetRegistry([{"id": "batch", "name": "Batch", "tab": "mart", "engine": "postgresql",
                                "host": "192.0.2.1", "port": 5432, "database": "db", "tls": "disable"}])
    provider = MartArtifactProvider(registry, tmp_path, [
        {"connection": "batch", "binding_id": "binding", "mart_id": "daily_event_totals",
         "source_config": "source.json", "model_config": "model.json"},
    ])
    row = _row(source_bytes, source_id="rees46", source_table="b2.app_events", mart_id="daily_event_totals",
               adapter_revision=revision, model_config_sha256=pin)
    artifacts = provider("batch", "binding", "daily_event_totals")
    assert derive_mart_lineage(row, **artifacts) == {
        "status": "partial", "missing": STAGES,
        "nodes": [{"kind": "mart", "name": "daily_event_totals"},
                  {"kind": "source_table", "name": "b2.app_events"}],
        "edges": [{"kind": "mart_input", "from": "b2.app_events", "to": "daily_event_totals"}],
    }
    assert derive_mart_lineage(row, **provider("batch", "wrong", "daily_event_totals"))[
        "reason"] == "source_config_missing"
    assert derive_mart_lineage(row, source_config=source_bytes)["reason"] == "model_config_missing"
    changed_model = model_bytes + b"\n"
    assert derive_mart_lineage(row, source_config=source_bytes, model_config=changed_model)[
        "reason"] == "model_config_digest_mismatch"
    assert derive_mart_lineage(row | {"model_config_sha256": sha256(changed_model).hexdigest()},
                               source_config=source_bytes, model_config=changed_model)[
        "reason"] == "b5_model_unrecognized"
    assert derive_mart_lineage(row | {"adapter_revision": "unknown"}, **artifacts)[
        "reason"] == "mart_definition_missing"


def test_repo_source_v2_fixture_keeps_only_explicit_mart_inputs():
    raw = B4_SOURCE.read_bytes()
    result = derive_mart_lineage(_row(raw, source_id="b4_event_time_fixture", source_table="events",
                                     mart_id="fixture_product_by_state"), source_config=raw)
    assert result == {
        "status": "partial", "missing": sorted([*STAGES, "measure_source_reference_missing"]),
        "nodes": [{"kind": "mart", "name": "fixture_product_by_state"},
                  {"kind": "source_table", "name": "products"}],
        "edges": [{"kind": "mart_input", "from": "products", "to": "fixture_product_by_state"}],
    }


def test_qualified_references_and_relationships_are_exact_and_deterministic(source):
    expected = {
        "status": "partial", "missing": STAGES,
        "nodes": [{"kind": "mart", "name": "daily"}, {"kind": "source_table", "name": "store.events"},
                  {"kind": "source_table", "name": "store.products"}],
        "edges": [
            {"kind": "mart_input", "from": "store.events", "to": "daily"},
            {"kind": "mart_input", "from": "store.products", "to": "daily"},
            {"kind": "source_relationship", "from": "store.events", "to": "store.products",
             "from_column": "product_id", "to_column": "product_id"},
        ],
    }
    assert _lineage(source) == expected
    source["tables"] = dict(reversed(list(source["tables"].items())))
    source["relationships"].reverse()
    source["relationships"].append(" store.events.product_id  ->  store.products.product_id ")
    source["marts"].reverse()
    assert _lineage(source) == expected


def test_matching_column_names_do_not_create_relationships(source):
    source["relationships"].pop(0)
    result = _lineage(source)
    assert [edge["kind"] for edge in result["edges"]] == ["mart_input", "mart_input"]
    assert result["missing"] == [*STAGES, "source_relationships_missing"]


def test_selected_tables_do_not_pick_up_an_unreferenced_bridge(source):
    source["relationships"] = ["store.events.product_id -> warehouse.products.product_id",
                               "warehouse.products.product_id -> store.products.product_id"]
    result = _lineage(source)
    assert result["missing"] == [*STAGES, "source_relationships_missing"]
    assert len(result["nodes"]) == 3
    assert all(edge["kind"] == "mart_input" for edge in result["edges"])


def test_unqualified_and_unresolved_references_do_not_fall_back_to_tables(source):
    source["marts"][0].update(measures=["amount"], by=["products.category", "absent.table.column"])
    result = _lineage(source)
    assert result == {"status": "missing", "reason": "mart_input_references_missing",
                      "nodes": [], "edges": [], "missing": sorted([*STAGES, "mart_input_reference_unresolved"])}


def test_partial_measure_references_report_missing_evidence(source):
    source["marts"][0]["measures"].append("unqualified_measure")
    assert _lineage(source)["missing"] == sorted([*STAGES, "measure_source_reference_missing"])


def test_custom_approval_metadata_does_not_supply_table_references(source):
    source["marts"] = [{"name": "daily", "op": "custom", "sql_sha256": "a" * 64,
                        "generated_by": "fixture", "approved_by": "fixture",
                        "approved_at": "2026-12-03T00:00:00Z", "label": "검토됨"}]
    result = _lineage(source, operation="custom")
    assert result["reason"] == "mart_input_references_missing"
    assert result["nodes"] == result["edges"] == []


@pytest.mark.parametrize("change, reason", [
    ({"source_id": "other"}, "config_source_mismatch"),
    ({"source_table": "warehouse.events"}, "registered_source_table_undeclared"),
    ({"mart_id": "other"}, "mart_definition_missing"),
    ({"operation": "ratio"}, "definition_binding_mismatch"),
    ({"source_config_sha256": None}, "source_config_digest_mismatch"),
])
def test_registration_must_match(source, change, reason):
    result = _lineage(source, **change)
    assert result["reason"] == reason
    assert result["nodes"] == result["edges"] == []


def test_ambiguous_mart_definition_is_rejected(source):
    source["marts"].append(source["marts"][0].copy())
    assert _lineage(source)["reason"] == "definition_binding_mismatch"


@pytest.mark.parametrize("relationship, reason", [
    ("store.events.product_id -> products.product_id", "source_relationship_table_undeclared"),
    ("store.events.product_id => store.products.product_id", "source_relationship_invalid"),
    ({"from": "store.events", "to": "store.products"}, "source_relationship_invalid"),
])
def test_relationship_requires_exact_declared_endpoints(source, relationship, reason):
    source["relationships"] = [relationship]
    result = _lineage(source)
    assert result["reason"] == reason
    assert result["edges"] == []


def test_real_schema_rejects_unknown_mart_input_and_hidden_stages(source):
    source["marts"][0]["source_tables"] = ["store.events"]
    assert _lineage(source)["reason"] == "source_config_invalid"
    del source["marts"][0]["source_tables"]
    source["tables"]["store.events"]["silver"] = "silver.events"
    assert _lineage(source)["reason"] == "source_config_invalid"


def test_file_source_reports_missing_tables():
    assert _lineage({"contract_version": 2, "source_id": "shop", "connection": {"kind": "file"},
                     "files": ["unused.csv"]})["reason"] == "source_tables_missing"


@pytest.mark.parametrize("raw, reason", [
    (b"source_id: shop\nsource_id: other\n", "source_config_invalid"),
    (b"&loop {key: *loop}", "source_config_invalid"),
    (b"\xff", "source_config_invalid"),
    (b"[" * 50 + b"]" * 50, "source_config_limit_exceeded"),
    (b"[" + b"0," * 17_000 + b"]", "source_config_limit_exceeded"),
    (b" " * (1024 * 1024 + 1), "source_config_limit_exceeded"),
])
def test_artifacts_are_bounded_even_with_matching_digests(raw, reason):
    result = derive_mart_lineage(_row(raw), source_config=raw)
    assert result["reason"] == reason
    assert result["nodes"] == result["edges"] == []


def test_digest_verification_precedes_parsing(source):
    raw = _bytes(source)
    result = derive_mart_lineage(_row(raw), source_config=b"&a [*a]")
    assert result["reason"] == "source_config_digest_mismatch"


def test_graph_limits_are_enforced(source):
    source["relationships"] *= 129
    assert _lineage(source)["reason"] == "lineage_limit_exceeded"
    source["relationships"] = []
    spec = source["tables"]["store.products"]
    source["tables"].update({f"store.dimension_{i}": spec for i in range(128)})
    source["marts"][0]["by"] = [f"store.dimension_{i}.product_id" for i in range(128)]
    assert _lineage(source)["reason"] == "lineage_limit_exceeded"
