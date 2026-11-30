"""Build an offline, synthetic CDC scenario from an already parsed capture.

SQL is descriptive PostgreSQL SQL with bound arguments. Consumer steps describe
contracts only: no driver, decoder API, persistence implementation or native LSN
is created here. Fixture pin verification belongs to the parent offline command.
"""
from copy import deepcopy


_INSERT = 'INSERT INTO cdc_orders (key, status, amount, data_origin) VALUES (%s, %s, %s, %s)'
_UPDATE = 'UPDATE cdc_orders SET status = %s, amount = %s, data_origin = %s WHERE key = %s'
_DELETE = 'DELETE FROM cdc_orders WHERE key = %s'
_DDL = (
    'CREATE TABLE cdc_orders ('
    'key TEXT PRIMARY KEY, status TEXT NOT NULL, amount INTEGER NOT NULL, '
    "data_origin TEXT NOT NULL CHECK (data_origin = 'synthetic'))"
)


def _insert_params(row):
    return (row['key'], row['status'], row['amount'], row['data_origin'])


def _sql(phase, sql, params=(), **metadata):
    return dict(phase=phase, session='source', sql=sql, params=params, **metadata)


def build_scenario(fixture):
    """Return a tuple of independent step dictionaries; never execute a step.

    The input is the parsed synthetic CDC fixture. Its integer positions remain
    symbolic capture positions and must never be used as PostgreSQL LSNs.
    """
    capture = deepcopy(fixture)
    if (capture['kind'] != 'synthetic_only'
            or capture['position_kind'] != 'synthetic_integer_not_native_lsn'):
        raise ValueError('A synthetic CDC capture is required')
    snapshot = capture['snapshot']
    changes = capture['changes']
    steps = [_sql('snapshot_begin', 'BEGIN'), _sql('snapshot_ddl', _DDL)]
    for row in snapshot['rows']:
        steps.append(_sql('snapshot_row', _INSERT, _insert_params(row)))
    steps.extend([
        _sql('snapshot_commit', 'COMMIT'),
        dict(phase='snapshot_boundary', rows=snapshot['rows'], checkpoint=snapshot['checkpoint']),
        dict(phase='checkpoint_boundary', checkpoint=snapshot['checkpoint'],
             position_kind=capture['position_kind']),
        dict(phase='decoder_boundary', position_kind=capture['position_kind'],
             mode='symbolic_capture_events'),
    ])
    checkpoint = snapshot['checkpoint']
    staged = 0
    for attempt in capture['steps']:
        failure = attempt['failure']
        if failure not in (None, 'before_durable', 'after_durable_before_advance'):
            raise ValueError('Unsupported symbolic failure')
        # 연산 번호는 합성 순번이며 PostgreSQL LSN과 대응하지 않는다.
        while staged < len(changes) and changes[staged]['lsn'] <= attempt['through']:
            event = changes[staged]
            if event['table'] != 'orders':
                raise ValueError('Only the fixed orders source is supported')
            op = event['op']
            if op == 'INSERT':
                sql, params = _INSERT, _insert_params(event['after'])
            elif op == 'UPDATE':
                row = event['after']
                sql, params = _UPDATE, (row['status'], row['amount'], row['data_origin'], event['key'])
            elif op == 'DELETE':
                sql, params = _DELETE, (event['key'],)
            else:
                raise ValueError('Unsupported source operation')
            steps.extend([
                _sql('source_begin', 'BEGIN'),
                _sql('source_change', sql, params, event=event,
                     operation_index=staged + 1,
                     operation_index_kind='synthetic_ordinal_not_native_lsn'),
                _sql('source_commit', 'COMMIT'),
            ])
            staged += 1
        events = [deepcopy(c) for c in changes if checkpoint < c['lsn'] <= attempt['through']]
        steps.append(dict(phase='peek', after=checkpoint, through=attempt['through'], events=events))
        # durable sink와 checkpoint는 서로 독립된 보존 경계다.
        if failure != 'before_durable':
            steps.append(dict(phase='durable_sink', through=attempt['through'],
                              contract='idempotent_apply_and_record_event_identity'))
        if failure is None:
            checkpoint = attempt['through']
            steps.append(dict(phase='advance_checkpoint', checkpoint=checkpoint))
        else:
            steps.append(dict(phase='failure', failure=failure))
            for phase in ('process_restart', 'reconnect'):
                steps.append(dict(phase=phase, restart_scope='consumer_process',
                                  preserve_durable_sink=True, preserve_checkpoint=True))
        steps.append(dict(phase='expect', **deepcopy(attempt)))
    steps.append(dict(phase='final_rows', expected_rows=capture['expected_final_rows']))
    return tuple(steps)
