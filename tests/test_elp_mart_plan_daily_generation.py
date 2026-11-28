"""Exercise rendering through elp, and fail closed on unsupported or stale plans."""
from dataclasses import asdict, replace
from hashlib import sha256
import sqlite3
from unittest.mock import Mock

from generalization.cli import _plan_file
from generalization.source_v2 import daily_aggregate
from test_elp_mart_plan import _plan
from test_synthetic_daily_aggregate import SYNTHETIC, _load


def test_elp_mart_plan_renders_only_matching_synthetic_daily_sql(tmp_path, monkeypatch):
    config = _load(SYNTHETIC)
    model = daily_aggregate.generate_daily_aggregate(config, config["marts"][0]["name"])
    assert model.definition_identity is not None
    code, report = _plan(tmp_path, SYNTHETIC)
    (normal,) = report["marts"]
    assert code == 3 and report["plan_status"] == "offline_preview"
    assert report["config_sha256"] == sha256(SYNTHETIC).hexdigest()
    assert report["execution_ready"] is normal["execution_ready"] is False
    assert normal["status"] == "aggregate_preview" and normal["join_path"] is None
    assert normal["definition_identity"] == asdict(model.definition_identity)
    assert normal["generated_sql"] == model.sql
    assert (normal["generated_sql_dialect"], normal["generated_sql_scope"]) == ("sqlite", "synthetic_only")
    assert "declared_key_uniqueness" in normal["checks_required"]

    # The very same CLI refuses to render a valid-looking but unbound amount column.
    unsupported = SYNTHETIC.replace(b"{amount_minor: amount_minor}", b"{amount_minor: another_column}")
    code, report = _plan(tmp_path, unsupported)
    assert code == 3 and report["configuration_valid"] is True
    assert report["marts"][0]["generated_sql"] is None
    assert "another_column" not in str(report)

    # A stale model from the internal generator cannot leak SQL or open an engine.
    config_path = tmp_path / "source.yaml"
    config_path.write_bytes(SYNTHETIC)
    connect = Mock(side_effect=AssertionError("planning opened SQLite"))
    monkeypatch.setattr(sqlite3, "connect", connect)
    assert _plan_file(config_path)[1]["marts"][0]["generated_sql"] == model.sql
    stale = replace(model, definition_identity=replace(model.definition_identity, mart_name="other_mart"))
    monkeypatch.setattr(daily_aggregate, "generate_daily_aggregate", lambda *_: stale)
    code, report = _plan_file(config_path)
    (denied,) = report["marts"]
    assert code == 3 and denied["generated_sql"] is None
    assert {"path": "marts[0]", "reason": "generated_definition_mismatch"} in denied["unresolved"]
    connect.assert_not_called()
