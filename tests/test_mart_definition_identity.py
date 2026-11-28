"""Verify identity through the existing CLI plan, SQLite check and mapping consumer."""
from dataclasses import replace
from hashlib import sha256
from unittest.mock import Mock

from generalization.source_v2 import daily_aggregate_candidate as runner
from generalization.source_v2.generated_metric_preview import preview_generated_metric
from generalization.source_v2.mart_identity import MartDefinitionIdentity
from test_elp_mart_plan import _plan
from test_synthetic_daily_aggregate import SYNTHETIC, _load


def test_only_the_planned_definition_reaches_validated_output_and_mapping(tmp_path, monkeypatch):
    config = _load(SYNTHETIC)
    events = (("a", "2026-01-01T00:00:00Z", 125),)
    name = config["marts"][0]["name"]
    code, report = _plan(tmp_path, SYNTHETIC)
    assert code == 3 and report["execution_ready"] is False
    planned = MartDefinitionIdentity(**report["marts"][0]["definition_identity"])
    assert (planned.source_id, planned.mart_name, planned.contract_version) == (config["source_id"], name, 2)
    assert report["config_sha256"] == sha256(SYNTHETIC).hexdigest()
    # The shared parsed-definition hash does not pretend to be the original YAML byte digest.
    compact = runner.generate_daily_aggregate(_load(b"# Irrelevant comment\n" + SYNTHETIC), name)
    assert compact.definition_identity == planned
    ready = runner.prepare_daily_aggregate(config, name, events, expected_identity=planned)
    assert (ready.status, ready.definition_identity, ready.rows) == (
        "ready_offline", planned, (("2026-01-01", 1, 125),),
    )
    assert ready.publication_allowed is False
    assert preview_generated_metric(config, events).catalog["sources"]

    # A different valid setting must stop before SQL or mapping; a stale generated artifact must too.
    changed = {**config, "connection": {**config["connection"], "secret_ref": "OTHER_FIXTURE_UNUSED"}}
    connect = Mock(side_effect=AssertionError("unmatched definition reached SQL"))
    monkeypatch.setattr(runner.sqlite3, "connect", connect)
    result = runner.prepare_daily_aggregate(changed, name, events, expected_identity=planned)
    assert (result.status, result.reason, result.rows) == ("failed_candidate", "planned_definition_mismatch", ())
    stale = replace(compact, definition_identity=replace(planned, mart_name="other_mart"))
    monkeypatch.setattr(runner, "generate_daily_aggregate", lambda *_: stale)
    result = runner.prepare_daily_aggregate(config, name, events, expected_identity=planned)
    assert (result.status, result.reason, result.rows) == ("failed_candidate", "generated_definition_mismatch", ())
    assert not preview_generated_metric(config, events).catalog["sources"]
    connect.assert_not_called()
