"""Pure overlap-increment plan for the parent's pinned, parsed capture fixture.

The returned dictionaries describe SQL and delivery/checkpoint events only.
There is no connection, executor, clock, file access, or import-time action.
"""
from datetime import datetime, timedelta


_CREATE = (
    'CREATE TABLE p0_incremental_events ('
    'key TEXT PRIMARY KEY, event_time TIMESTAMPTZ NOT NULL, '
    'commit_time TIMESTAMPTZ NOT NULL, data_origin TEXT NOT NULL)'
)
_INSERT = (
    'INSERT INTO p0_incremental_events '
    '(key, event_time, commit_time, data_origin) '
    'VALUES (%s, %s::timestamptz, %s::timestamptz, %s)'
)
_READ = (
    'SELECT key, event_time, commit_time, data_origin '
    'FROM p0_incremental_events '
    'WHERE event_time >= %s::timestamptz '
    'AND event_time <= %s::timestamptz ORDER BY key'
)


def _instant(value):
    return datetime.fromisoformat(value.replace('Z', '+00:00'))


def build_scenario(fixture):
    """Return deterministic steps; fixture byte validation belongs to the parent.

    Sessions name independent PostgreSQL connections. SQL steps are ordered;
    delivery repeats selected rows by key and checkpoint advances after delivery.
    Reconciliation reuses the bounded reader with the original checkpoint.
    """
    steps = []

    def sql(phase, session, statement, params=()):
        steps.append(dict(phase=phase, session=session, sql=statement, params=params))

    def insert(session, row):
        sql('insert', session, _INSERT,
            tuple(row[name] for name in ('key', 'event_time', 'commit_time', 'data_origin')))

    def read(phase, lower, upper):
        # 읽기마다 새 트랜잭션을 열어 이전 스냅샷을 다음 관측에 재사용하지 않는다.
        sql('begin', 'reader', 'BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY')
        sql(phase, 'reader', _READ, (lower, upper))
        sql('commit', 'reader', 'COMMIT')

    sql('begin', 'setup', 'BEGIN')
    sql('setup', 'setup', _CREATE)
    sql('commit', 'setup', 'COMMIT')
    rows = fixture['rows']
    delayed = next(row for row in rows if row['key'] == '01')
    # A의 INSERT가 B보다 먼저 수행되지만 첫 읽기까지 COMMIT하지 않는다.
    sql('begin', 'writer_a', 'BEGIN')
    insert('writer_a', delayed)
    groups = {}
    for row in rows:
        if row['key'] != '01':
            groups.setdefault(row['commit_time'], []).append(row)
    schedule = sorted(set(groups) | {delayed['commit_time']}, key=_instant)
    cursor = 0
    previous = fixture['initial_checkpoint']
    for run in fixture['runs']:
        while cursor < len(schedule) and _instant(schedule[cursor]) <= _instant(run['at']):
            at = schedule[cursor]
            # commit_time은 일정/페이로드일 뿐, SQL 가시성 필터가 아니다.
            if at == delayed['commit_time']:
                sql('commit', 'writer_a', 'COMMIT')
            if at in groups:
                sql('begin', 'writer_b', 'BEGIN')
                for row in sorted(groups[at], key=lambda row: row['key']):
                    insert('writer_b', row)
                sql('commit', 'writer_b', 'COMMIT')
            cursor += 1
        lower = (_instant(previous) - timedelta(minutes=fixture['overlap_minutes']))
        read('read', lower.isoformat().replace('+00:00', 'Z'), run['at'])
        steps.append(dict(phase='delivery', extra_delivery_keys=tuple(run['extra_delivery_keys'])))
        steps.append(dict(phase='checkpoint', at=run['at']))
        previous = run['at']
    # 겹침 창 밖의 04도 원래 체크포인트부터 다시 읽어 복구한다.
    read('reconcile', fixture['initial_checkpoint'], previous)
    return tuple(steps)
