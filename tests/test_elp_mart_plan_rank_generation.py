"""Exercise the existing synthetic rank generator through the actual plan command."""
from dataclasses import asdict, replace
import sqlite3
from sqlite3 import dbapi2
from unittest.mock import Mock

from generalization.cli import _load, _plan_file
from generalization.source_v2.mart_plan import preview_marts
from generalization.source_v2.validator import assess_safety
from test_elp_mart_plan import _plan

_CHECK_FIELDS = {'rank_check_sql', 'rank_check_sql_params', 'checks_status'}

# Reuse the source fixture verbatim, without importing its SQL execution tests.
SYNTHETIC = b"""
contract_version: 2
source_id: synthetic_object_rank
connection: {kind: postgres, secret_ref: FIXTURE_UNUSED, read_from: replica_or_cdc}
tables:
  synthetic_rank_events:
    role: event_stream
    key: event_id
    time: event_ts_utc
    capture: cdc
    mapping: {object_id: object_id}
marts:
  - name: top_objects
    op: rank
    measure: event_count
    by: [synthetic_rank_events.object_id]
    top_n: 2
"""


def test_rank_plan_only_renders_the_confirmed_synthetic_binding(tmp_path, monkeypatch):
    config = _load(SYNTHETIC)
    name = config['marts'][0]['name']
    code, report = _plan(tmp_path, SYNTHETIC)
    (rank,) = report['marts']
    assert code == 3 and rank['status'] == 'rank_preview'
    from generalization.source_v2 import object_rank

    model = object_rank.generate_object_rank(config, name)
    assert rank['execution_ready'] is report['execution_ready'] is False
    assert rank['join_path'] is None
    assert rank['generated_sql'] == model.sql and 'limit ?' in model.sql
    # Both statements must be the generator's original text and share the validated N.
    assert rank['generated_sql_params'] == [2]
    assert rank['rank_check_sql'] == model.rank_check_sql
    assert rank['rank_check_sql_params'] == rank['generated_sql_params']
    assert rank['checks_status'] == 'not_run'
    assert rank['generated_sql_dialect'] == 'sqlite' and rank['generated_sql_scope'] == 'synthetic_only'
    assert model.definition_identity is not None
    assert rank['definition_identity'] == asdict(model.definition_identity)

    print(f'supported exit={code}; status={rank["status"]}; params={rank["generated_sql_params"]}; '
          f'check_params={rank["rank_check_sql_params"]}; checks_status={rank["checks_status"]}; '
          f'execution_ready={rank["execution_ready"]}; both SQL texts match generator')

    # Preserve the existing exit code for valid-but-unsupported plans.
    for raw in (SYNTHETIC.replace(b'top_n: 2', b'top_n: 0'),
                SYNTHETIC.replace(b'by: [synthetic_rank_events.object_id]', b'by: [synthetic_rank_events.other_id]')):
        code, report = _plan(tmp_path, raw)
        (denied,) = report['marts']
        assert code == 3 and report['configuration_valid'] is True
        assert denied['status'] == 'operator_not_planned' and denied['generated_sql'] is None
        assert 'generated_sql_params' not in denied and _CHECK_FIELDS.isdisjoint(denied)
        print(f'unsupported exit={code}; status={denied["status"]}; generated_sql={denied["generated_sql"]}; '
              f'check_fields={sorted(_CHECK_FIELDS.intersection(denied))}')

    # `within` remains unresolved under the current validator; do not render SQL.
    with_partition = SYNTHETIC.replace(b'top_n: 2', b'top_n: 2\n    within: [synthetic_rank_events.object_id]')
    code, report = _plan(tmp_path, with_partition)
    assert code == 2 and report['marts'] == []
    assert any(issue['path'] == 'marts[0].within' for issue in report['errors'])
    print(f'within exit={code}; marts={report["marts"]}')

    changed = _load(SYNTHETIC.replace(b'top_n: 2', b'top_n: 3'))
    assert assess_safety(changed)['configuration_valid'] is True
    rejected = preview_marts(changed, assess_safety(config))
    assert rejected['marts'] == [] and _CHECK_FIELDS.isdisjoint(rejected)
    assert rejected['errors'] == [{'path': '$', 'reason': 'validation_config_unbound'}]

    # The normal and stale-artifact paths never open a SQL connection.
    config_file = tmp_path / 'source.yaml'
    config_file.write_bytes(SYNTHETIC)
    connect = Mock(side_effect=AssertionError('plan opened SQLite'))
    monkeypatch.setattr(sqlite3, 'connect', connect)
    monkeypatch.setattr(dbapi2, 'connect', connect)
    code, offline = _plan_file(config_file)
    (checked_preview,) = offline['marts']
    assert code == 3 and checked_preview == rank
    stale = replace(model, definition_identity=replace(model.definition_identity, mart_name='other_mart'))
    monkeypatch.setattr(object_rank, 'generate_object_rank', lambda *_: stale)
    (denied,) = _plan_file(config_file)[1]['marts']
    assert denied['generated_sql'] is None and 'generated_sql_params' not in denied
    assert _CHECK_FIELDS.isdisjoint(denied)
    assert {'path': 'marts[0]', 'reason': 'generated_definition_mismatch'} in denied['unresolved']
    connect.assert_not_called()
    print('validation_config_unbound and generated_definition_mismatch: no check SQL; SQLite connections=0')
