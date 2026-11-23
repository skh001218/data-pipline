"""세 등록 역할과 dbt 검사 경계를 PostgreSQL 없이 확인한다."""

from datetime import date
from types import SimpleNamespace

import pytest


def test_registered_scope_reads_only_bound_roles(monkeypatch):
    from ingest import registered_candidate as adapter

    cursor = object()
    first = date(2019, 10, 2)
    names = {role: f"t2_{number:032x}" for number, role in enumerate(("ops", "core", "marts"), 1)}
    targets = {table: 100 + index for index, table in enumerate(adapter._TABLE_ROLE)}
    layout = {
        "schemas": names, "schema_oids": dict(zip(names.values(), (1, 2, 3))),
        "relations": targets, "registry_birth_runs": dict.fromkeys(names.values(), "first"),
    }
    reads = []

    def read(observed, *, expected_owner, target_aliases):
        assert observed is cursor and expected_owner == "fixture" and target_aliases == names
        reads.append("등록")
        return layout

    monkeypatch.setattr(adapter, "_registry_reader", lambda: read)
    registered = adapter._read_layout(cursor, "fixture", names, {})
    assert reads == ["등록"]
    assert registered.names["fct_events"].as_string() == f'"{names["core"]}"."fct_events"'
    assert registered.names["session_index"].as_string() == f'"{names["ops"]}"."session_index"'
    assert registered.names["mart_funnel_ordered"].as_string() == f'"{names["marts"]}"."mart_funnel_ordered"'
    assert set(registered.names) == set(targets)

    monkeypatch.setattr(adapter, "_model_rules", lambda day, end: (None, None))
    scope = adapter.PreparedPublishScope("work", first, first)
    built = []
    monkeypatch.setattr(adapter, "_build_relations", lambda cursor, names, day, *_: built.append((names, day)))
    adapter._prepare_scope_tables(cursor, scope, "source", "current_d", registered)
    identifiers, observed_day = built.pop()
    assert observed_day == first
    assert identifiers["source"].as_string() == '"source"."current_d"'
    assert identifiers["old_events"] == registered.names["fct_events"]
    assert identifiers["old_sessions"] == registered.names["fct_sessions"]
    assert identifiers["old_combos"] == registered.names["dim_product_attr_combo"]
    assert identifiers["old_index"] == registered.names["session_index"]


@pytest.mark.parametrize("failure", ["검사 실패", "관계 교체", None])
def test_gate_requires_success_and_same_oids(monkeypatch, tmp_path, failure):
    from ingest import registered_candidate as adapter

    gate = SimpleNamespace(composite_schema="composite", run_id="next", candidate={"replace_keys": 42})
    probes = []

    def inspect():
        probes.append("식별자")
        witness = gate if len(probes) == 1 or failure != "관계 교체" else SimpleNamespace(
            composite_schema=gate.composite_schema, run_id=gate.run_id, candidate={"replace_keys": 43},
        )
        return witness

    def dbt_runner(command, scope, schema, run_id, profiles_dir, dbt_env):
        assert (command, scope, schema, run_id, profiles_dir, dbt_env) == (
            "test", "scope", "composite", "next", tmp_path, {},
        )
        probes.append("dbt")
        if failure == "검사 실패":
            raise RuntimeError(failure)

    if failure:
        with pytest.raises(RuntimeError, match=failure):
            adapter._test_bound_candidate(inspect, dbt_runner, "scope", gate, tmp_path, {})
    else:
        assert adapter._test_bound_candidate(inspect, dbt_runner, "scope", gate, tmp_path, {}) is gate
    expected = ["식별자", "dbt"] if failure == "검사 실패" else ["식별자", "dbt", "식별자"]
    assert probes == expected


@pytest.mark.parametrize("same_oids", [True, False])
def test_publish_checks_tested_witness_and_passes_hold_through(monkeypatch, same_oids):
    from contextlib import nullcontext
    from dataclasses import replace
    import sys

    from ingest import registered_candidate as adapter

    candidate, composite, previous = (f"t2_{number:032x}" for number in range(10, 13))
    ledger = {candidate: 10, composite: 11}
    gate = adapter._TestedCandidate(candidate, 10, "검사", {"replace_keys": 40}, composite, 11, {}, None)
    actual = gate if same_oids else replace(gate, candidate={"replace_keys": 41})
    actions = []
    hold = {"status": "hold", "previous_schema_oid": 12, "previous_identity_confirmed": False}

    class Cursor:
        def execute(self, statement):
            actions.append("트랜잭션 설정")

    connection = SimpleNamespace(transaction=nullcontext, cursor=lambda **_: nullcontext(Cursor()))
    monkeypatch.setattr(adapter, "_require_idle", lambda connection: None)
    monkeypatch.setattr(adapter, "_bind_layout", lambda *args: gate.layout)
    monkeypatch.setattr(adapter, "_schema_identities", lambda *args: None)
    monkeypatch.setattr(adapter, "_lock_tables", lambda *args: None)
    monkeypatch.setattr(adapter, "_candidate_witness", lambda *args: actual)

    def publish(observed, **kwargs):
        assert observed is connection
        assert kwargs == {
            "candidate_schema": candidate, "previous_schema": previous,
            "created_schemas": ledger, "expected_owner": "fixture", "run_id": "게시", "target_aliases": None,
        }
        actions.append("공유 게시")
        return hold

    monkeypatch.setitem(sys.modules, "ingest.pg_incremental_publish", SimpleNamespace(
        publish_registered_candidate=publish,
    ))
    kwargs = dict(previous_schema=previous, created_schemas=ledger, expected_owner="fixture", run_id="게시")
    if same_oids:
        assert adapter.publish_tested_candidate(connection, gate, **kwargs) is hold
        assert actions == ["트랜잭션 설정", "공유 게시"]
    else:
        with pytest.raises(ValueError, match="후보 관계 OID"):
            adapter.publish_tested_candidate(connection, gate, **kwargs)
        assert actions == ["트랜잭션 설정"]
    assert ledger == {candidate: 10, composite: 11}


def test_lock_tables_uses_real_psycopg_identifier_api():
    """실제 Identifier로 잠금 SQL을 조립해 대역이 가렸던 API 오류를 재현한다."""
    from psycopg import sql
    from ingest import registered_candidate as adapter

    statements = []
    cursor = SimpleNamespace(execute=lambda query: statements.append(query.as_string()))
    adapter._lock_tables(cursor, [sql.Identifier("t2_02", "z"), sql.Identifier("t2_01", "a")])
    assert statements == ['LOCK TABLE ONLY "t2_01"."a", ONLY "t2_02"."z" IN SHARE MODE']

