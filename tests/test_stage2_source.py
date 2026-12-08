import json
from dataclasses import replace
from unittest.mock import Mock

import pytest

from db_explorer.source_config import compile_source_config
from db_explorer.source_first_load import CollectionMode, FirstLoadResult, RelationLoad
from db_explorer.source_jobs import SourceJobs, read_collection_status
from db_explorer.source_store import SourceStore
from db_explorer.stage2_source import (
    FirstLoadEvidence,
    SourceProvenance,
    Stage2SourceError,
    resolve_stage2_source,
)


def inspected_table(name, fields):
    return {
        "id": f"pg:public:{name}",
        "schema": "public",
        "name": name,
        "columns": [{"name": col, "type": kind, "nullable": nullable} for col, kind, nullable in fields],
        "primaryKey": ["id"],
    }


@pytest.fixture
def registration(tmp_path, monkeypatch):
    orders = inspected_table("orders", [
        ("id", "bigint", False),
        ("order_date", "date", False),
        ("created_at", "timestamp(3) with time zone", True),
        ("imported_at", "timestamp with time zone", False),
        ("invalid_precision", "timestamp(7) with time zone", False),
        ("timestamp_alias", "timestamptz", False),
        ("amount", "numeric(12,2)", True),
        ("subtotal", "double precision", None),
        ("clock", "time without time zone", True),
        ("days", "date[]", True),
        ("money_domain", "private.amount_domain", True),
        ("description", "text", True),
        ("region", "character varying(30)", False),
        ("category_code", "varchar", None),
        ("labels", "text[]", True),
        ("category_domain", "private.category", True),
        ("QuotedNumber", "integer", True),
    ])
    customers = inspected_table("customers", [("credit_limit", "numeric", True)])
    config = compile_source_config(
        source_id="src_shop",
        verified_inspect={"objects": [orders, customers]},
        tables=[
            {"objectId": orders["id"], "mode": "snapshot", "keyColumn": "id", "timeColumn": None},
            {"objectId": customers["id"], "mode": "snapshot", "keyColumn": None, "timeColumn": None},
        ],
    )
    config.update(action="connect", status="connecting", name="Shop", username="private-reader",
                  target_id="internal-target")
    store = SourceStore(tmp_path / "registry.sqlite", tmp_path / "credential.key")
    version = store.save("src_shop", config, actor="fixture-admin", expected_version=0,
                         collection_credential="private-collection-secret")
    root = tmp_path / "private-loads"
    root.mkdir()
    # Exercise the actual status record without a worker, connector or live DB.
    jobs = SourceJobs(None, store, root)
    try:
        jobs._record_collection(version)
    finally:
        jobs.close()
    credential = Mock(side_effect=AssertionError("metadata resolution read a credential"))
    monkeypatch.setattr(store, "get_collection_credential", credential)
    yield store, version, root
    credential.assert_not_called()


@pytest.fixture
def evidence(registration):
    _, version, root = registration
    directory = root / "attempt"
    directory.mkdir()
    (directory / "warehouse").mkdir()
    for name in ("catalog.sqlite", "silver.sqlite"):
        # The trusted result is independent of path existence. These files
        # intentionally contain invalid SQLite to catch accidental data reads.
        (directory / name).write_text("private-row-payload")
    return FirstLoadEvidence(
        SourceProvenance("src_shop", version.version, version.config_sha256, "pg:public:orders", "public.orders"),
        FirstLoadResult(directory, (
            RelationLoad("public", "customers", (), CollectionMode.SNAPSHOT, "relation_1", 8, 8, 8),
            RelationLoad("public", "orders", ("id",), CollectionMode.SNAPSHOT, "relation_2", 0, 0, 0),
        )),
    )


def resolve(registration, lookup=None, *, source_id="src_shop", relation="public.orders"):
    store, _, root = registration
    return resolve_stage2_source(store, source_id=source_id, relation=relation, load_root=root, first_load=lookup)


def test_verified_handoff_separates_registered_metadata_from_artifacts(registration, evidence):
    lookup = Mock(return_value=evidence)
    source = resolve(registration, lookup)
    directory = evidence.result.directory
    lookup.assert_called_once_with(evidence.provenance)
    assert source.provenance == evidence.provenance
    assert source.metadata.effective_write_capability is None
    assert source.artifacts.bronze_identifier == ("bronze", "relation_2")
    assert source.artifacts.bronze_catalog_name == "source_first_load"
    assert source.artifacts.bronze_catalog == directory / "catalog.sqlite"
    assert source.artifacts.bronze_warehouse == directory / "warehouse"
    assert source.artifacts.silver_table == "relation_2"
    assert source.artifacts.silver_database == directory / "silver.sqlite"
    context = source.model_context()
    assert context == {
        "source_id": "src_shop",
        "version": 1,
        "relation": "public.orders",
        "date_columns": [
            {"name": "order_date", "type_name": "date", "nullable": False},
            {"name": "created_at", "type_name": "timestamp(3) with time zone", "nullable": True},
            {"name": "imported_at", "type_name": "timestamp with time zone", "nullable": False},
        ],
        "numeric_columns": [
            {"name": "id", "type_name": "bigint", "nullable": False},
            {"name": "amount", "type_name": "numeric(12,2)", "nullable": True},
            {"name": "subtotal", "type_name": "double precision", "nullable": None},
        ],
        "categorical_columns": [
            {"name": "description", "type_name": "text", "nullable": True},
            {"name": "region", "type_name": "character varying(30)", "nullable": False},
            {"name": "category_code", "type_name": "varchar", "nullable": None},
        ],
    }
    context["numeric_columns"].clear()
    context["categorical_columns"][0]["name"] = "changed"
    assert len(source.model_context()["numeric_columns"]) == 3
    assert source.model_context()["categorical_columns"][0]["name"] == "description"
    for private in ("private-", "fixture-admin", "internal-target", "customers", "relation_2", "sqlite"):
        assert private not in json.dumps(source.model_context())


def test_no_categorical_key_for_a_relation_without_text_columns(registration, evidence):
    _, version, _ = registration
    customer = replace(
        evidence, provenance=SourceProvenance(
            "src_shop", version.version, version.config_sha256, "pg:public:customers", "public.customers",
        ),
    )
    source = resolve(registration, lambda _: customer, relation="public.customers")
    assert "categorical_columns" not in source.model_context()


def test_status_telemetry_and_files_do_not_supply_evidence(registration, evidence):
    store, version, _ = registration
    assert read_collection_status(store, version)[1]["lastVerifiedCollectionAt"]
    assert evidence.result.directory.is_dir()
    with pytest.raises(Stage2SourceError, match="^first_load_evidence_required$"):
        resolve(registration)


def test_lookup_errors_expose_only_the_dependency_code(registration):
    lookup = Mock(side_effect=OSError("private artifact backend address"))
    with pytest.raises(Stage2SourceError, match="^first_load_evidence_unavailable$") as error:
        resolve(registration, lookup)
    assert error.value.__suppress_context__


def test_verification_requires_a_server_supplied_root(registration, evidence):
    store, _, _ = registration
    with pytest.raises(Stage2SourceError, match="^first_load_root_required$"):
        resolve_stage2_source(store, source_id="src_shop", relation="public.orders", first_load=lambda _: evidence)


@pytest.mark.parametrize("source_id,relation,code", [
    ("src_absent", "public.orders", "source_not_current_and_loaded"),
    ("src_shop", "orders", "relation_not_selected"),
    ("src_shop", "public.Orders", "relation_not_selected"),
    ("src_shop", "other.orders", "relation_not_selected"),
    ("src_shop", "public.orders,public.customers", "relation_not_selected"),
    ("src_shop", ("public.orders",), "invalid_source_selector"),
])
def test_rejects_ineligible_selectors_before_evidence_lookup(registration, source_id, relation, code):
    lookup = Mock()
    with pytest.raises(Stage2SourceError, match=f"^{code}$"):
        resolve(registration, lookup, source_id=source_id, relation=relation)
    lookup.assert_not_called()


@pytest.mark.parametrize("status,load_status,remove,code", [
    ("suspended", "active", False, "source_not_current_and_loaded"),
    ("connecting", None, False, "source_not_current_and_loaded"),
    ("connecting", "failed", False, "source_not_current_and_loaded"),
    ("active", "active", True, "relation_not_selected"),
    ("active", "active", False, "first_load_evidence_mismatch"),
])
def test_latest_registration_controls_resolution(registration, evidence, status, load_status, remove, code):
    store, version, _ = registration
    config = version.config
    config["status"] = status
    if remove:
        config["tables"] = config["tables"][1:]
    store.save(version.source_id, config, actor="fixture-admin", expected_version=version.version,
               load_status=load_status)
    lookup = Mock(return_value=evidence)
    with pytest.raises(Stage2SourceError, match=f"^{code}$"):
        resolve(registration, lookup)
    if code == "first_load_evidence_mismatch":
        assert lookup.call_args.args[0].version == 2
    else:
        lookup.assert_not_called()


@pytest.mark.parametrize("provenance_change", [
    {"source_id": "src_other"},
    {"config_sha256": "another-digest"},
    {"object_id": "another-object"},
    {"relation": "public.customers"},
])
def test_evidence_must_bind_the_exact_registration(registration, evidence, provenance_change):
    unbound = replace(evidence, provenance=replace(evidence.provenance, **provenance_change))
    with pytest.raises(Stage2SourceError, match="^first_load_evidence_mismatch$"):
        resolve(registration, lambda _: unbound)


@pytest.mark.parametrize("row_change", [
    {"silver_count": 1},
    {"key": ()},
    {"configured_mode": CollectionMode.CDC},
    {"schema": "private"},
    {"target_table": "relation_1"},
    {"target_table": "../relation_2"},
])
def test_inconsistent_relation_result_is_refused(registration, evidence, row_change):
    other, row = evidence.result.relations
    result = replace(evidence.result, relations=(other, replace(row, **row_change)))
    with pytest.raises(Stage2SourceError, match="^first_load_evidence_mismatch$"):
        resolve(registration, lambda _: replace(evidence, result=result))


@pytest.mark.parametrize("location", ["missing", "outside_root", "symlink"])
def test_artifact_path_must_stay_in_the_trusted_attempt(registration, evidence, location):
    directory = evidence.result.directory
    silver = directory / "silver.sqlite"
    if location == "missing":
        silver.unlink()
    elif location == "outside_root":
        outside = directory.parent.parent / directory.name
        directory.rename(outside)
        evidence = replace(evidence, result=replace(evidence.result, directory=outside))
    else:
        other = directory.parent / "other.sqlite"
        silver.rename(other)
        silver.symlink_to(other)
    with pytest.raises(Stage2SourceError, match="^first_load_location_unavailable$"):
        resolve(registration, lambda _: evidence)


def test_version_change_during_lookup_is_refused(registration, evidence):
    store, version, _ = registration

    def lookup(_):
        store.save(version.source_id, {**version.config, "status": "suspended"}, actor="fixture-admin",
                   expected_version=version.version, load_status="active")
        return evidence

    with pytest.raises(Stage2SourceError, match="^source_not_current_and_loaded$"):
        resolve(registration, lookup)
