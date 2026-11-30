"""실제 DB 없이 SQL/이벤트 접점과 소비자 경계를 독립적으로 검사한다."""
import copy
import importlib.util
import json
from pathlib import Path

from generalization.p0_cdc_scenario import build_scenario


FIXTURES = Path(__file__).parent / 'fixtures' / 'p0_capture'
spec = importlib.util.spec_from_file_location('capture_oracle', FIXTURES / 'oracle.py')
oracle = importlib.util.module_from_spec(spec)
spec.loader.exec_module(oracle)


def fixture():
    return json.loads((FIXTURES / 'cdc.json').read_text())


def test_sql_event_seam_and_fixture_oracle():
    captured = fixture()
    original = copy.deepcopy(captured)
    steps = build_scenario(captured)
    assert isinstance(steps, tuple)
    assert captured == original
    assert all(isinstance(s, dict) and 'phase' in s for s in steps)
    sql_steps = [s for s in steps if 'sql' in s]
    assert all({'session', 'sql', 'params'} <= s.keys() for s in sql_steps)
    assert all(isinstance(s['params'], tuple) for s in sql_steps)
    assert steps[0]['sql'] == 'BEGIN'
    assert any(s['sql'].startswith('CREATE TABLE ') for s in sql_steps)
    rows = {}
    in_transaction = False
    changes = []
    # SQL 모양과 바인딩을 독립 해석하여 fixture 오라클과 비교한다.
    for step in steps:
        if 'sql' not in step:
            continue
        sql, params = step['sql'], step['params']
        if sql == 'BEGIN':
            assert not in_transaction
            in_transaction = True
        elif sql == 'COMMIT':
            assert in_transaction
            in_transaction = False
        else:
            assert in_transaction
            if sql.startswith('CREATE TABLE '):
                assert params == ()
            elif sql == 'INSERT INTO cdc_orders (key, status, amount, data_origin) VALUES (%s, %s, %s, %s)':
                key, status, amount, origin = params
                rows[key] = dict(key=key, status=status, amount=amount, data_origin=origin)
            elif sql == 'UPDATE cdc_orders SET status = %s, amount = %s, data_origin = %s WHERE key = %s':
                status, amount, origin, key = params
                rows[key] = dict(key=key, status=status, amount=amount, data_origin=origin)
            elif sql == 'DELETE FROM cdc_orders WHERE key = %s':
                del rows[params[0]]
            else:
                raise AssertionError(sql)
        if step['phase'] == 'source_change':
            changes.append(step)
            event = captured['changes'][len(changes) - 1]
            assert step['event'] == event
            assert step['operation_index'] == len(changes)
            assert step['operation_index_kind'] == 'synthetic_ordinal_not_native_lsn'
            assert sorted(rows.values(), key=lambda r: r['key']) == oracle.full_cdc(captured, event['lsn'])
    assert not in_transaction
    assert len(changes) == len(captured['changes'])
    assert sorted(rows.values(), key=lambda r: r['key']) == captured['expected_final_rows']
    assert sum(s['sql'] == 'BEGIN' for s in sql_steps) == 6
    captured['changes'][0]['after']['amount'] = 999
    assert changes[0]['event']['after']['amount'] == 20


def test_symbolic_failure_replay_and_independent_preservation():
    captured = fixture()
    steps = build_scenario(captured)
    sink = {r['key']: r for r in captured['snapshot']['rows']}
    checkpoint = captured['snapshot']['checkpoint']
    durable_events = set()
    pending = []
    duplicates = 0
    failed = False
    seen = []
    snapshots = [s for s in steps if s['phase'] == 'snapshot_boundary']
    assert snapshots == [dict(phase='snapshot_boundary', rows=captured['snapshot']['rows'], checkpoint=10)]
    assert any(s['phase'] == 'checkpoint_boundary' and s['checkpoint'] == 10 for s in steps)
    assert any(s['phase'] == 'decoder_boundary' for s in steps)
    for step in steps:
        phase = step['phase']
        if phase == 'peek':
            assert step['after'] == checkpoint
            pending = [c for c in captured['changes'] if checkpoint < c['lsn'] <= step['through']]
            assert step['events'] == pending
            duplicates = sum(c['lsn'] in durable_events for c in pending)
            failed = False
        elif phase == 'durable_sink':
            assert not failed
            for event in pending:
                if event['op'] == 'DELETE':
                    sink.pop(event['key'], None)
                else:
                    sink[event['key']] = event['after']
                durable_events.add(event['lsn'])
        elif phase == 'advance_checkpoint':
            assert not failed
            assert all(c['lsn'] in durable_events for c in pending)
            checkpoint = step['checkpoint']
        elif phase == 'failure':
            failed = True
            seen.append(step['failure'])
        elif phase in ('process_restart', 'reconnect'):
            assert failed
            assert step['preserve_durable_sink'] is True
            assert step['preserve_checkpoint'] is True
            assert step['restart_scope'] == 'consumer_process'
        elif phase == 'expect':
            assert checkpoint == step['expected_checkpoint']
            assert sorted(sink.values(), key=lambda r: r['key']) == step['expected_rows']
            assert duplicates == step['expected_replay_duplicates']
            seen.append(step)
    expectations = [s for s in steps if s['phase'] == 'expect']
    assert expectations == [dict(phase='expect', **s) for s in captured['steps']]
    assert [s['expected_checkpoint'] for s in expectations[:3]] == [10, 10, 30]
    assert expectations[2]['expected_replay_duplicates'] == 2
    assert [s for s in seen if isinstance(s, str)] == ['before_durable', 'after_durable_before_advance']
    assert sorted(sink.values(), key=lambda r: r['key']) == captured['expected_final_rows']
    # 장애 직전 경계가 각각 peek / durable인지 직접 검사한다.
    for index, step in enumerate(steps):
        if step['phase'] == 'failure':
            expected = 'peek' if step['failure'] == 'before_durable' else 'durable_sink'
            assert steps[index - 1]['phase'] == expected
            assert [s['phase'] for s in steps[index + 1:index + 3]] == ['process_restart', 'reconnect']


def test_values_stay_bound_and_final_rows_stay_original():
    captured = fixture()
    baseline = build_scenario(captured)
    # 값에 SQL 문자가 있어도 SQL 본문은 고정되고 params만 바뀐다.
    hostile = "new'); DROP TABLE cdc_orders; --"
    captured['snapshot']['rows'][0]['status'] = hostile
    captured['changes'][0]['after']['status'] = hostile
    changed = build_scenario(captured)
    assert [s['sql'] for s in changed if 'sql' in s] == [s['sql'] for s in baseline if 'sql' in s]
    assert sum(hostile in s['params'] for s in changed if 'sql' in s) == 2
    assert changed[-1] == dict(phase='final_rows', expected_rows=fixture()['expected_final_rows'])
