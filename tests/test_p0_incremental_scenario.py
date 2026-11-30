"""고정 fixture와 독립 오라클로 SQL/이벤트 경계만 검사한다. DB는 사용하지 않는다."""
import copy
import importlib.util
import json
from pathlib import Path

from generalization.p0_incremental_scenario import build_scenario


CAPTURE = Path(__file__).parent / 'fixtures' / 'p0_capture'
SPEC = importlib.util.spec_from_file_location('incremental_oracle', CAPTURE / 'oracle.py')
ORACLE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ORACLE)


def fixture():
    return json.loads((CAPTURE / 'incremental.json').read_text())


def test_overlap_sql_event_seam():
    source = fixture()
    before = copy.deepcopy(source)
    steps = build_scenario(source)
    assert source == before
    assert isinstance(steps, tuple)
    assert steps == build_scenario(source)
    pending, committed, target = {}, {}, {}
    reads, observations = [], []
    previous = source['initial_checkpoint']
    read_rows = []
    columns = ('key', 'event_time', 'commit_time', 'data_origin')
    for step in steps:
        assert isinstance(step, dict) and 'phase' in step
        if 'sql' in step:
            assert {'session', 'sql', 'params'} <= step.keys()
            assert isinstance(step['params'], tuple)
            sql, session = step['sql'], step['session']
            if sql.startswith('CREATE TABLE'):
                assert step['phase'] == 'setup'
                assert 'p0_incremental_events' in sql and 'TIMESTAMPTZ' in sql
            elif sql.startswith('BEGIN'):
                assert session not in pending
                pending[session] = []
            elif sql.startswith('INSERT'):
                assert sql == ('INSERT INTO p0_incremental_events '
                               '(key, event_time, commit_time, data_origin) '
                               'VALUES (%s, %s::timestamptz, %s::timestamptz, %s)')
                row = dict(zip(columns, step['params']))
                assert row in source['rows']
                pending[session].append(row)
            elif sql == 'COMMIT':
                committed.update((r['key'], r) for r in pending.pop(session))
            else:
                assert session == 'reader'
                # commit_time 조건 없이 실제 COMMIT 이벤트만 가시성을 결정한다.
                assert sql == ('SELECT key, event_time, commit_time, data_origin '
                               'FROM p0_incremental_events '
                               'WHERE event_time >= %s::timestamptz '
                               'AND event_time <= %s::timestamptz ORDER BY key')
                lower, upper = map(ORACLE.instant, step['params'])
                read_rows = [r for _, r in sorted(committed.items())
                             if lower <= ORACLE.instant(r['event_time']) <= upper]
                if step['phase'] == 'read':
                    index = len(reads)
                    run = source['runs'][index]
                    assert upper == ORACLE.instant(run['at'])
                    assert (ORACLE.instant(previous) - lower).total_seconds() == 15 * 60
                    expected = ORACLE.eligible(source['rows'], previous, run['at'], 15)
                    assert [r['key'] for r in read_rows] == expected
                    observations.append((copy.deepcopy(pending), copy.deepcopy(committed)))
                    reads.append([r['key'] for r in read_rows])
                else:
                    assert step['phase'] == 'reconcile'
                    assert step['params'] == (source['initial_checkpoint'], source['runs'][-1]['at'])
                    assert sorted(set(committed) - set(target)) == source['expected_missing_before_reconciliation']
                    target.update((r['key'], r) for r in read_rows)
                    assert list(sorted(target.values(), key=lambda r: r['key'])) == source['expected_after_repair']
        elif step['phase'] == 'delivery':
            run = source['runs'][len(reads) - 1]
            assert step['extra_delivery_keys'] == tuple(run['extra_delivery_keys'])
            by_key = {r['key']: r for r in read_rows}
            delivery = read_rows + [by_key[key] for key in step['extra_delivery_keys']]
            assert [r['key'] for r in delivery] == run['expected_read']
            target.update((r['key'], r) for r in delivery)
            assert list(sorted(target.values(), key=lambda r: r['key'])) == run['expected_rows']
        else:
            assert step['phase'] == 'checkpoint'
            previous = step['at']
            assert previous == source['runs'][len(reads) - 1]['at']
    assert reads == [['02'], ['01', '02', '03'], ['02', '03', '05', '06'], ['03', '06']]
    assert observations[0][0]['writer_a'][0]['key'] == '01'
    assert '01' not in observations[0][1]
    assert '01' in observations[1][1]
    assert set(observations[0][1]) == {'02'}
    assert set(observations[1][1]) == {'01', '02', '03'}
    assert set(observations[2][1]) == {r['key'] for r in source['rows']}
    assert not pending


def test_writer_a_insert_precedes_writer_b_and_first_read():
    steps = build_scenario(fixture())
    inserts = [(i, s) for i, s in enumerate(steps) if s.get('sql', '').startswith('INSERT')]
    a_index, a = inserts[0]
    b_index, b = inserts[1]
    first_read = next(i for i, s in enumerate(steps) if s['phase'] == 'read')
    a_commit = next(i for i, s in enumerate(steps)
                    if s.get('session') == 'writer_a' and s.get('sql') == 'COMMIT')
    b_commit = next(i for i, s in enumerate(steps)
                    if s.get('session') == 'writer_b' and s.get('sql') == 'COMMIT')
    assert a['session'] == 'writer_a' and a['params'][0] == '01'
    assert b['session'] == 'writer_b' and b['params'][0] == '02'
    assert a_index < b_index < b_commit < first_read < a_commit
    assert sum(s['phase'] == 'read' for s in steps) == 4
    assert steps[-2]['phase'] == 'reconcile'
    assert steps[-1] == dict(phase='commit', session='reader', sql='COMMIT', params=())
    second_read = [i for i, s in enumerate(steps) if s['phase'] == 'read'][1]
    assert a_commit < second_read


def test_overlap_and_recovery_bounds_and_payload_are_bound():
    source = fixture()
    source['overlap_minutes'] = 20
    source['initial_checkpoint'] = '2026-01-01T09:44:00Z'
    # 값에 SQL 모양의 문자열이 있어도 SQL 본문이나 식별자로 조합하지 않는다.
    payload = "synthetic'); DROP TABLE p0_incremental_events; --"
    source['rows'][0]['data_origin'] = payload
    steps = build_scenario(source)
    reads = [s for s in steps if s['phase'] == 'read']
    assert [s['params'] for s in reads] == [
        ('2026-01-01T09:24:00Z', '2026-01-01T10:00:00Z'),
        ('2026-01-01T09:40:00Z', '2026-01-01T10:10:00Z'),
        ('2026-01-01T09:50:00Z', '2026-01-01T10:20:00Z'),
        ('2026-01-01T10:00:00Z', '2026-01-01T10:20:00Z'),
    ]
    recovery = [s for s in steps if s['phase'] == 'reconcile']
    assert len(recovery) == 1
    assert recovery[0]['params'] == (source['initial_checkpoint'], source['runs'][-1]['at'])
    assert recovery[0]['sql'] == reads[0]['sql']
    assert all(payload not in s.get('sql', '') for s in steps)
    assert next(s for s in steps if s.get('sql', '').startswith('INSERT'))['params'][-1] == payload
