import json

import pytest

from db_explorer import source_config
from db_explorer.source_config import SourceConfigError, compile_source_config
from generalization.source_v2.validator import validate


def inspected_table(object_id, *, schema="sales", name="Orders", cdc=True):
    return {
        "id": object_id,
        "schema": schema,
        "name": name,
        "kind": "table",
        "columns": [
            {"name": "ID", "type": "bigint", "nullable": False},
            {"name": "changed_at", "type": "timestamp with time zone", "nullable": False},
            {"name": "other.id", "type": "bigint", "nullable": True},
        ],
        "primaryKey": ("ID",),
        "uniqueKeys": (),
        "timeColumns": ("changed_at",),
        "cdc": cdc,
        "estimatedRows": 12,
    }


def table(object_id="orders", mode="snapshot", key=None, time=None):
    return {"objectId": object_id, "mode": mode, "keyColumn": key, "timeColumn": time}


def relation(**changes):
    return {
        "fromObjectId": "orders",
        "fromColumn": "other.id",
        "toObjectId": "other",
        "toColumn": "ID",
        "definition": "",
        **changes,
    }


def term(**changes):
    return {"objectId": "orders", "column": None, "term": "주문", "definition": "Placed orders", **changes}


@pytest.fixture
def inspect():
    return {"objects": [
        inspected_table("orders"),
        inspected_table("other", schema="archive.daily", name="Orders.2026", cdc=False),
        inspected_table("unselected", name="Unselected"),
    ]}


def compile_config(inspect, tables, **kwargs):
    return compile_source_config(source_id="source-42", verified_inspect=inspect, tables=tables, **kwargs)


@pytest.mark.parametrize(("mode", "key", "time"), [
    ("snapshot", None, None),
    ("snapshot", "ID", "changed_at"),
    ("incremental", "ID", "changed_at"),
    ("cdc", "ID", None),
    ("cdc", "ID", "changed_at"),
])
def test_exact_mode_key_and_time(inspect, mode, key, time):
    selection = table(mode=mode, key=key, time=time)
    result = compile_config(inspect, [selection])
    assert json.loads(json.dumps(result)) == result
    assert result == {
        "format": "db_explorer_source",
        "version": 1,
        "source_id": "source-42",
        "engine": "postgres",
        "tables": [{
            **selection,
            "schema": "sales",
            "name": "Orders",
            "columns": inspect["objects"][0]["columns"],
        }],
        "relations": [],
        "terms": [],
    }
    result["tables"][0]["columns"][0]["name"] = "local change"
    assert inspect["objects"][0]["columns"][0]["name"] == "ID"


def test_relations_and_terms_preserve_exact_structured_targets(inspect):
    result = compile_config(
        inspect,
        [table(), table("other")],
        relations=[relation(definition="Declared mapping only")],
        terms=[term(), term(objectId="other", column="other.id")],
    )
    assert [(t["schema"], t["name"]) for t in result["tables"]] == [
        ("sales", "Orders"), ("archive.daily", "Orders.2026"),
    ]
    assert result["relations"] == [{
        "from": {"objectId": "orders", "column": "other.id"},
        "to": {"objectId": "other", "column": "ID"},
        "definition": "Declared mapping only",
    }]
    assert result["terms"] == [term(), term(objectId="other", column="other.id")]


def test_verified_single_column_unique_constraint_can_be_selected(inspect):
    inspect["objects"][0].update(primaryKey=("ID", "other.id"), uniqueKeys=(("ID",),))
    result = compile_config(inspect, [table(mode="cdc", key="ID")])
    assert result["tables"][0]["keyColumn"] == "ID"


@pytest.mark.parametrize(("selection", "code", "field"), [
    (table("stale"), "unknown_object", "objectId"),
    (table(mode="full"), "invalid_mode", "mode"),
    (table("other", "cdc", "ID"), "cdc_unavailable", "mode"),
    (table(mode="cdc"), "invalid_columns", "keyColumn"),
    (table(mode="incremental", key="ID"), "invalid_columns", "timeColumn"),
    (table(key="id"), "invalid_columns", "keyColumn"),
    (table(key="changed_at"), "invalid_columns", "keyColumn"),
    (table(time="removed"), "invalid_columns", "timeColumn"),
    (table(time="ID"), "invalid_columns", "timeColumn"),
    (table(key=["ID"]), "invalid_text", "keyColumn"),
])
def test_rejects_invalid_table_selections(inspect, selection, code, field):
    with pytest.raises(SourceConfigError) as error:
        compile_config(inspect, [selection])
    assert (error.value.code, error.value.path) == (code, f"tables[0].{field}")


@pytest.mark.parametrize(("field", "value", "selection", "code"), [
    ("primaryKey", ["ID", "other.id"], table(key="ID"), "invalid_columns"),
    ("primaryKey", [], table(key="ID"), "invalid_columns"),
    ("primaryKey", ["other.id"], table(key="other.id"), "invalid_columns"),
    ("timeColumns", [], table(time="changed_at"), "invalid_columns"),
    ("cdc", 1, table(mode="cdc", key="ID"), "cdc_unavailable"),
])
def test_does_not_infer_inspection_evidence(inspect, field, value, selection, code):
    inspect["objects"][0][field] = value
    with pytest.raises(SourceConfigError) as error:
        compile_config(inspect, [selection])
    assert error.value.code == code


def test_incremental_time_must_be_nonnull(inspect):
    inspect["objects"][0]["columns"][1]["nullable"] = None
    with pytest.raises(SourceConfigError, match=r"invalid_columns at tables\[0\].timeColumn"):
        compile_config(inspect, [table(mode="incremental", key="ID", time="changed_at")])


@pytest.mark.parametrize(("rows", "code"), [
    ([], "empty_selection"),
    ([table(), table()], "duplicate_object"),
    ([{**table(), "schema": "request-override"}], "invalid_fields"),
    ([{**table(), "password": "secret"}], "invalid_fields"),
])
def test_rejects_invalid_selection_shape_without_echoing_values(inspect, rows, code):
    with pytest.raises(SourceConfigError) as error:
        compile_config(inspect, rows)
    assert error.value.code == code
    assert "secret" not in str(error.value)
    assert "request-override" not in str(error.value)


def test_ambiguous_inspection_identity_is_rejected(inspect):
    inspect["objects"].append(inspected_table("alias"))
    with pytest.raises(SourceConfigError, match="duplicate_object"):
        compile_config(inspect, [table()])


@pytest.mark.parametrize(("kwargs", "code"), [
    ({"relations": [relation(toObjectId="unselected")]}, "unknown_object"),
    ({"relations": [relation(toColumn="stale")]}, "invalid_columns"),
    ({"relations": [relation(fromColumn=None)]}, "invalid_text"),
    ({"relations": [relation(toObjectId="orders", toColumn="other.id")]}, "same_relation_endpoint"),
    ({"terms": [term(objectId="unselected")]}, "unknown_object"),
    ({"terms": [term(column="stale")]}, "invalid_columns"),
    ({"terms": [term(term="  ")]}, "invalid_text"),
    ({"terms": [term(definition="")]}, "invalid_text"),
])
def test_rejects_stale_and_invalid_relation_and_term_references(inspect, kwargs, code):
    with pytest.raises(SourceConfigError) as error:
        compile_config(inspect, [table(), table("other")], **kwargs)
    assert error.value.code == code


@pytest.fixture
def legacy():
    return {
        "schema": "sales",
        "connection": {
            "kind": "postgres",
            "secret_ref": "COLLECTION_SECRET_REF",
            "read_from": "replica_or_cdc",
        },
        "tables": {
            "orders": {"role": "event_stream", "overlap_minutes": 15},
            "other": {"role": "entity_state"},
        },
    }


def test_legacy_projection_validates_real_contract_in_pinned_schema(inspect, legacy, monkeypatch):
    inspect["objects"][1] = inspected_table("other", name="Accounts")
    selection = [
        table(mode="incremental", key="ID", time="changed_at"),
        table("other", "cdc", "ID"),
    ]
    checks = []

    def check(contract):
        checks.append(contract)
        return validate(contract)

    monkeypatch.setattr(source_config, "validate", check)
    result = compile_config(
        inspect, selection, relations=[relation(fromColumn="ID")], source_v2_options=legacy,
    )
    assert result["source_v2"]["schema"] == "sales"
    contract = result["source_v2"]["config"]
    assert checks == [contract]
    assert validate(contract) == []
    assert contract == {
        "contract_version": 2,
        "source_id": "source-42",
        "connection": legacy["connection"],
        "tables": {
            "Orders": {"key": "ID", "capture": "incremental", "time": "changed_at",
                       "role": "event_stream", "overlap_minutes": 15},
            "Accounts": {"key": "ID", "capture": "cdc", "role": "entity_state"},
        },
        "relationships": ["Orders.ID -> Accounts.ID"],
    }


@pytest.mark.parametrize("unsupported", ["snapshot", "schema", "dotted", "description", "terms"])
def test_legacy_projection_fails_closed_without_relabeling_or_dropping(inspect, legacy, unsupported):
    inspect["objects"][1] = inspected_table("other", name="Accounts")
    rows = [table(mode="incremental", key="ID", time="changed_at"), table("other", "cdc", "ID")]
    options = {"relations": [relation(fromColumn="ID")]}
    if unsupported == "snapshot":
        rows[1] = table("other")
    elif unsupported == "schema":
        inspect["objects"][1]["schema"] = "archive"
    elif unsupported == "dotted":
        options["relations"] = [relation()]
    elif unsupported == "description":
        options["relations"] = [relation(fromColumn="ID", definition="Join note")]
    else:
        options["terms"] = [term()]
    with pytest.raises(SourceConfigError, match="unsupported_source_v2"):
        compile_config(inspect, rows, source_v2_options=legacy, **options)


@pytest.mark.parametrize("invalid", ["role", "missing_overlap", "connection"])
def test_legacy_required_metadata_is_checked_and_never_invented(inspect, legacy, invalid):
    legacy["tables"].pop("other")
    if invalid == "role":
        legacy["tables"]["orders"]["role"] = "dimension"
    elif invalid == "missing_overlap":
        legacy["tables"]["orders"].pop("overlap_minutes")
    else:
        legacy["connection"]["password"] = "secret"
    with pytest.raises(SourceConfigError) as error:
        compile_config(
            inspect,
            [table(mode="incremental", key="ID", time="changed_at")],
            source_v2_options=legacy,
        )
    assert error.value.code == ("invalid_fields" if invalid == "missing_overlap" else "invalid_source_v2")
    assert "secret" not in str(error.value)
