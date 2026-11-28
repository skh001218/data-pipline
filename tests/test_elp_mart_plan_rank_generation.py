"""Exercise the existing synthetic rank generator through the actual plan command."""
from dataclasses import asdict, replace
import sqlite3
from unittest.mock import Mock

from generalization.cli import _load, _plan_file
from generalization.source_v2 import object_rank
from test_elp_mart_plan import _plan
from test_synthetic_object_rank import SYNTHETIC


def test_rank_plan_only_renders_the_confirmed_synthetic_binding(tmp_path, monkeypatch):
    config = _load(SYNTHETIC)
    name = config['marts'][0]['name']
    model = object_rank.generate_object_rank(config, name)
    code, report = _plan(tmp_path, SYNTHETIC)
    (rank,) = report['marts']
    assert code == 3 and rank['status'] == 'rank_preview'
    assert rank['execution_ready'] is report['execution_ready'] is False
    assert rank['join_path'] is None
    assert rank['generated_sql'] == model.sql and 'limit ?' in model.sql
    assert rank['generated_sql_params'] == [2]
    assert rank['generated_sql_dialect'] == 'sqlite' and rank['generated_sql_scope'] == 'synthetic_only'
    assert model.definition_identity is not None
    assert rank['definition_identity'] == asdict(model.definition_identity)

    # Preserve the existing exit code for valid-but-unsupported plans.
    for raw in (SYNTHETIC.replace(b'top_n: 2', b'top_n: 0'),
                SYNTHETIC.replace(b'by: [synthetic_rank_events.object_id]', b'by: [synthetic_rank_events.other_id]')):
        code, report = _plan(tmp_path, raw)
        (denied,) = report['marts']
        assert code == 3 and report['configuration_valid'] is True
        assert denied['status'] == 'operator_not_planned' and denied['generated_sql'] is None
        assert 'generated_sql_params' not in denied

    # The normal and stale-artifact paths never open a SQL connection.
    config_file = tmp_path / 'source.yaml'
    config_file.write_bytes(SYNTHETIC)
    connect = Mock(side_effect=AssertionError('plan opened SQLite'))
    monkeypatch.setattr(sqlite3, 'connect', connect)
    assert _plan_file(config_file)[1]['marts'][0]['generated_sql'] == model.sql
    stale = replace(model, definition_identity=replace(model.definition_identity, mart_name='other_mart'))
    monkeypatch.setattr(object_rank, 'generate_object_rank', lambda *_: stale)
    (denied,) = _plan_file(config_file)[1]['marts']
    assert denied['generated_sql'] is None and 'generated_sql_params' not in denied
    assert {'path': 'marts[0]', 'reason': 'generated_definition_mismatch'} in denied['unresolved']
    connect.assert_not_called()
