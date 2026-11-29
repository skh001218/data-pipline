"""Exercise rendering through elp, and fail closed on unsupported or stale plans."""
from dataclasses import asdict, replace
from hashlib import sha256
import sqlite3
from sqlite3 import dbapi2
from unittest.mock import Mock

from generalization.cli import _load, _plan_file
from generalization.source_v2.mart_plan import preview_marts
from generalization.source_v2.validator import assess_safety
from test_elp_mart_plan import _plan
# Use the donor fixture without importing tests that execute SQL.
SYNTHETIC = b"""
contract_version: 2
source_id: synthetic_daily_aggregate
connection: {kind: postgres, secret_ref: FIXTURE_UNUSED, read_from: replica_or_cdc}
tables:
  synthetic_aggregate_events:
    role: event_stream
    key: event_id
    time: event_ts_utc
    capture: cdc
    measures_from: {amount_minor: amount_minor}
definitions: {timezone_for_calendar: UTC}
marts:
  - name: daily_event_totals
    op: aggregate
    grains: [day]
    measures: [event_count, amount_minor_sum]
"""


def test_elp_mart_plan_renders_only_matching_synthetic_daily_sql(tmp_path, monkeypatch):
    config = _load(SYNTHETIC)
    code, report = _plan(tmp_path, SYNTHETIC)
    (normal,) = report["marts"]
    assert code == 3 and report["plan_status"] == "offline_preview"
    assert report["config_sha256"] == sha256(SYNTHETIC).hexdigest()
    assert report["execution_ready"] is normal["execution_ready"] is False
    assert normal["status"] == "aggregate_preview" and normal["join_path"] is None
    assert normal["generated_sql"] is not None
    from generalization.source_v2 import daily_aggregate

    model = daily_aggregate.generate_daily_aggregate(config, normal["name"])
    assert model.definition_identity is not None
    assert normal["definition_identity"] == asdict(model.definition_identity)
    assert normal["generated_sql"] == model.sql
    assert (normal["generated_sql_dialect"], normal["generated_sql_scope"]) == ("sqlite", "synthetic_only")
    assert "declared_key_uniqueness" in normal["checks_required"]

    print(f'daily supported: exit={code}; status={normal["status"]}; scope={normal["generated_sql_scope"]}; '
          f'execution_ready={normal["execution_ready"]}; SQL matches generator')

    # The very same CLI refuses to render a valid-looking but unbound amount column.
    unsupported = SYNTHETIC.replace(b"{amount_minor: amount_minor}", b"{amount_minor: another_column}")
    code, report = _plan(tmp_path, unsupported)
    assert code == 3 and report["configuration_valid"] is True
    assert report["marts"][0]["generated_sql"] is None
    assert "another_column" not in str(report)
    print(f'daily unsupported: exit={code}; status={report["marts"][0]["status"]}; generated_sql={report["marts"][0]["generated_sql"]}')

    # Even an unchanged daily definition cannot use validation of another full config.
    changed = _load(SYNTHETIC.replace(b'FIXTURE_UNUSED', b'OTHER_UNUSED'))
    assert assess_safety(changed)['configuration_valid'] is True
    rejected = preview_marts(changed, assess_safety(config))
    assert rejected['errors'] == [{'path': '$', 'reason': 'validation_config_unbound'}]
    assert rejected['marts'] == []

    # A stale model from the internal generator cannot leak SQL or open an engine.
    config_path = tmp_path / "source.yaml"
    config_path.write_bytes(SYNTHETIC)
    connect = Mock(side_effect=AssertionError("planning opened SQLite"))
    monkeypatch.setattr(sqlite3, "connect", connect)
    monkeypatch.setattr(dbapi2, "connect", connect)
    offline_code, offline = _plan_file(config_path)
    assert offline_code == 3 and offline["marts"] == [normal]
    stale = replace(model, definition_identity=replace(model.definition_identity, mart_name="other_mart"))
    monkeypatch.setattr(daily_aggregate, "generate_daily_aggregate", lambda *_: stale)
    code, report = _plan_file(config_path)
    (denied,) = report["marts"]
    assert code == 3 and denied["generated_sql"] is None
    assert {"path": "marts[0]", "reason": "generated_definition_mismatch"} in denied["unresolved"]
    connect.assert_not_called()
    print('daily digest and generated identity mismatches: SQL not shown; SQLite connections=0')
