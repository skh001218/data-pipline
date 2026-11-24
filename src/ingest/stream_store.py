"""주입된 psycopg 연결로 실행하는 세대 전용 PostgreSQL 멱등 sink.

연결은 호출자가 소유한다. 진입 시 idle 연결만 받으므로 성공 반환은 실제
트랜잭션 종료 뒤에만 일어난다. 예외·불명확한 COMMIT은 그대로 전파하며
재시도·연결 생성·환경 설정 로드·정리 작업은 하지 않는다.

SQL 배치: 아래 TABLES의 여섯 표만 생성한다. 시간은 kernel과 같은 epoch
microseconds(bigint)이며 각 표는 query_name과 progress 외래 키로 동일 세대를 한정한다.
정규화 원문은 record 열에 보존한다.
"""
import base64
import binascii
from dataclasses import dataclass
import json
import re
from uuid import UUID

from psycopg import Connection, sql
from psycopg.pq import TransactionStatus
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from ingest.stream_batch import classify_stream_batch, validate_stage_range


TABLES = ("progress", "stage_batch", "received_records", "stream_events",
          "stream_metrics", "batch_ledger")


@dataclass(frozen=True)
class StreamStore:
    """생성 시 확인한 소유 표식·OID·세대 설정의 불변 핸들."""
    schema: str
    schema_oid: int
    owner: str
    marker: str
    relation_oids: dict[str, int]
    query_name: str
    run_generation: str
    topic: str
    partition: int
    window_us: int
    horizon_us: int
    future_tolerance_us: int


# 각 표의 정의는 B 및 부모 fixture가 그대로 확인할 수 있는 공개 SQL 배치다.
_LAYOUT = {
    "progress": """
        query_name text PRIMARY KEY, run_generation text NOT NULL,
        checkpoint_generation text NOT NULL CHECK (checkpoint_generation = run_generation),
        start_intent_us bigint CHECK (start_intent_us >= 0),
        topic text NOT NULL, "partition" integer NOT NULL CHECK ("partition" = 0),
        start_offset bigint NOT NULL CHECK (start_offset >= 0),
        next_offset bigint NOT NULL CHECK (next_offset >= start_offset),
        max_event_time_us bigint, boundary_us bigint,
        time_unit text NOT NULL DEFAULT 'us' CHECK (time_unit = 'us'),
        commit_seq bigint NOT NULL CHECK (commit_seq >= 0),
        status text NOT NULL CHECK (status IN ('running','finalized')),
        end_offset_exclusive bigint CHECK (end_offset_exclusive >= next_offset),
        window_us bigint NOT NULL CHECK (window_us > 0),
        horizon_us bigint NOT NULL CHECK (horizon_us >= 0),
        future_tolerance_us bigint NOT NULL CHECK (future_tolerance_us >= 0),
        UNIQUE (query_name, topic, "partition")
    """,
    "stage_batch": """
        query_name text NOT NULL,
        batch_id bigint NOT NULL CHECK (batch_id >= 0), topic text NOT NULL,
        "partition" integer NOT NULL CHECK ("partition" = 0),
        "offset" bigint NOT NULL CHECK ("offset" >= 0), record jsonb NOT NULL,
        t_us bigint, kafka_ts_us bigint NOT NULL,
        CHECK ((record->>'t_us')::bigint IS NOT DISTINCT FROM t_us),
        CHECK ((record->>'kafka_ts_us')::bigint = kafka_ts_us),
        CHECK (jsonb_typeof(record) = 'object'),
        CHECK ((record->>'offset')::bigint = "offset"),
        PRIMARY KEY (query_name, batch_id, topic, "partition", "offset")
    """,
    "received_records": """
        query_name text NOT NULL,
        topic text NOT NULL, "partition" integer NOT NULL CHECK ("partition" = 0),
        "offset" bigint NOT NULL CHECK ("offset" >= 0),
        classification text NOT NULL CHECK (classification IN
            ('malformed','future','duplicate','late','accepted')),
        record jsonb NOT NULL,
        t_us bigint, kafka_ts_us bigint NOT NULL,
        CHECK ((record->>'t_us')::bigint IS NOT DISTINCT FROM t_us),
        CHECK ((record->>'kafka_ts_us')::bigint = kafka_ts_us),
        CHECK (jsonb_typeof(record) = 'object'),
        CHECK ((record->>'offset')::bigint = "offset"),
        PRIMARY KEY (query_name, topic, "partition", "offset")
    """,
    "stream_events": """
        query_name text NOT NULL,
        event_id text NOT NULL, event_time_us bigint NOT NULL, category text NOT NULL,
        topic text NOT NULL, "partition" integer NOT NULL CHECK ("partition" = 0),
        "offset" bigint NOT NULL CHECK ("offset" >= 0), record jsonb NOT NULL,
        CHECK (jsonb_typeof(record) = 'object'),
        CHECK ((record->>'offset')::bigint = "offset"),
        PRIMARY KEY (query_name, event_id),
        UNIQUE (query_name, topic, "partition", "offset")
    """,
    "stream_metrics": """
        query_name text NOT NULL,
        window_start_us bigint NOT NULL, window_end_us bigint NOT NULL, metric text NOT NULL, dim text NOT NULL,
        value bigint NOT NULL CHECK (value >= 0), finalized boolean NOT NULL,
        CHECK (metric = 'events_by_cat' OR (metric = 'events' AND dim = '')),
        PRIMARY KEY (query_name, window_start_us, metric, dim)
    """,
    "batch_ledger": """
        query_name text NOT NULL,
        batch_id bigint NOT NULL CHECK (batch_id >= 0),
        commit_seq bigint NOT NULL UNIQUE CHECK (commit_seq > 0),
        topic text NOT NULL, "partition" integer NOT NULL CHECK ("partition" = 0),
        lo bigint, hi bigint, "count" bigint NOT NULL CHECK ("count" >= 0),
        empty boolean NOT NULL, f_prev_us bigint, f_new_us bigint,
        CHECK ((empty AND "count" = 0 AND lo IS NULL AND hi IS NULL) OR
               (NOT empty AND "count" > 0 AND lo >= 0 AND hi >= lo
                AND "count" = hi - lo + 1)),
        PRIMARY KEY (query_name, batch_id)
    """,
}


# 새 스키마 생성 정의에만 추가한다. 기존 객체 ALTER는 수행하지 않는다.
for _raw_table in ('stage_batch', 'received_records'):
    for _raw_name in ('raw_key', 'raw_value'):
        _LAYOUT[_raw_table] += (
            f", {_raw_name} bytea GENERATED ALWAYS AS "
            f"(decode(record->>'{_raw_name}_b64', 'base64')) STORED")


def _timestamp_us(column):
    """정수 day/remainder로 UTC 표현을 만든다. 전체 epoch를 float로 바꾸지 않는다.

    PG 정수 나눗셈의 음수 몫·나머지도 합이 원래 us와 같다. 생성 열은
    원천 bigint만 참조하므로 LIKE INCLUDING ALL에 외부 관계 의존성을 더하지 않는다.
    실제 생성식 유효성과 미세초 표현은 부모 native 검증 대상이다.
    """
    return (f"((TIMESTAMP '1970-01-01 00:00:00' + "
            f"({column} / 86400000000) * INTERVAL '1 day' + "
            f"({column} % 86400000000) * INTERVAL '1 microsecond') "
            "AT TIME ZONE 'UTC')")


# 시간 계산·키는 bigint에만 의존한다. 표현 열 실패/overflow는 DB 오류로 전파한다.
for _name, _times in {
    'progress': (('max_event_time', 'max_event_time_us'), ('boundary', 'boundary_us')),
    'stage_batch': (('event_ts', 't_us'), ('kafka_ts', 'kafka_ts_us')),
    'received_records': (('event_ts', 't_us'), ('kafka_ts', 'kafka_ts_us')),
    'stream_events': (('event_time', 'event_time_us'),),
    'stream_metrics': (('window_start', 'window_start_us'), ('window_end', 'window_end_us')),
    'batch_ledger': (('f_prev', 'f_prev_us'), ('f_new', 'f_new_us')),
}.items():
    for _display, _integer_column in _times:
        _LAYOUT[_name] += (f", {_display} timestamptz GENERATED ALWAYS AS "
                           f"({_timestamp_us(_integer_column)}) STORED")


def _nonnegative(value, name):
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"invalid {name}")


def _idle(connection):
    # 바깥 트랜잭션의 savepoint 성공을 최종 커밋 성공으로 보고하지 않는다.
    if connection.info.transaction_status != TransactionStatus.IDLE:
        raise ValueError("stream store requires an idle caller-owned connection")


def _table(store, name):
    return sql.Identifier(store.schema, name)


def _execute(cur, store, statement, params=()):
    cur.execute(sql.SQL(statement).format(**{
        name: _table(store, name) for name in TABLES
    }), params)
    return cur


def _catalog(cur, schema):
    cur.execute("""SELECT n.oid AS schema_oid, pg_catalog.pg_get_userbyid(n.nspowner)
        AS owner, pg_catalog.obj_description(n.oid, 'pg_namespace') AS marker,
        current_user AS actor FROM pg_catalog.pg_namespace n WHERE n.nspname = %s""",
                (schema,))
    namespace = cur.fetchone()
    if namespace is None:
        raise RuntimeError("owned schema is missing")
    cur.execute("""SELECT c.relname, c.oid, c.relkind,
        pg_catalog.pg_get_userbyid(c.relowner) AS owner
        FROM pg_catalog.pg_class c WHERE c.relnamespace = %s
        AND c.relkind IN ('r','p','f') ORDER BY c.relname""",
                (namespace['schema_oid'],))
    return namespace, cur.fetchall()


def _check_owned(cur, store):
    namespace, relations = _catalog(cur, store.schema)
    if (namespace['schema_oid'] != store.schema_oid
            or namespace['owner'] != store.owner
            or namespace['actor'] != store.owner
            or namespace['marker'] != store.marker
            or {r['relname']: r['oid'] for r in relations}
            != store.relation_oids
            or any(r['owner'] != store.owner or r['relkind'] != 'r'
                   for r in relations)
            or tuple(r['relname'] for r in relations) != tuple(sorted(TABLES))):
        raise RuntimeError("owned schema identity mismatch")


def _locked_progress(cur, store):
    _nonnegative(store.partition, "partition")
    classify_stream_batch([], run_generation=store.run_generation, accepted_ids=set(),
                          F_prev_us=None, max_event_time_us=None,
                          window_us=store.window_us,
                          horizon_us=store.horizon_us,
                          future_tolerance_us=store.future_tolerance_us)
    _check_owned(cur, store)
    # 교체·삭제 DDL을 막은 뒤 OID를 다시 대조한다. 모든 writer가 같은 순서다.
    cur.execute(sql.SQL('LOCK TABLE {} IN ACCESS SHARE MODE').format(
        sql.SQL(', ').join(_table(store, name) for name in sorted(TABLES))))
    _check_owned(cur, store)
    _execute(cur, store, 'SELECT * FROM {progress} FOR UPDATE')
    rows = cur.fetchall()
    if len(rows) != 1:
        raise ValueError("progress must contain exactly one owned query")
    p = rows[0]
    expected = dict(query_name=store.query_name, run_generation=store.run_generation,
                    topic=store.topic, partition=store.partition, time_unit='us',
                    window_us=store.window_us,
                    horizon_us=store.horizon_us,
                    future_tolerance_us=store.future_tolerance_us)
    if store.partition != 0 or any(p[k] != v for k, v in expected.items()):
        raise ValueError("progress identity/config mismatch")
    return p


def _ledger(cur, store, batch_id):
    return _execute(cur, store, """SELECT * FROM {batch_ledger}
        WHERE query_name = %s AND batch_id = %s""",
                    (store.query_name, batch_id)).fetchone()


def create_stream_store(connection: Connection, *, schema, owner_token, query_name,
                        run_generation, topic, start_offset, window_seconds,
                        horizon_seconds, future_tolerance_seconds) -> StreamStore:
    """충돌을 채택하지 않고 새 전용 스키마·여섯 표를 원자적으로 생성한다."""
    if (not isinstance(schema, str) or len(schema.encode('utf-8')) > 63
            or re.fullmatch(r'(?:t2_|stream_)[a-z0-9_]*', schema) is None):
        raise ValueError("invalid owned schema name")
    try:
        token = str(owner_token)
        UUID(token)
    except (ValueError, TypeError, AttributeError) as exc:
        raise ValueError("owner_token must be an explicit ownership UUID") from exc
    if (not isinstance(run_generation, str) or not run_generation
            or topic != 'shop.events.replay.' + run_generation
            or not isinstance(query_name, str)
            or not query_name.endswith('-' + run_generation)):
        raise ValueError("query/topic generation mismatch")
    _nonnegative(start_offset, 'start_offset')
    # 생성 호환 입력만 초에서 올린다. 내부와 저장 경로는 정수 us로 고정한다.
    for name, value in (("window_seconds", window_seconds),
                        ("horizon_seconds", horizon_seconds),
                        ("future_tolerance_seconds", future_tolerance_seconds)):
        _nonnegative(value, name)
    window_us = window_seconds * 1_000_000
    horizon_us = horizon_seconds * 1_000_000
    future_tolerance_us = future_tolerance_seconds * 1_000_000
    classify_stream_batch([], run_generation=run_generation, accepted_ids=set(),
                          F_prev_us=None, max_event_time_us=None,
                          window_us=window_us, horizon_us=horizon_us,
                          future_tolerance_us=future_tolerance_us)
    _idle(connection)
    marker = 'elp-stage5-owned:' + token
    with connection.transaction():
        with connection.cursor(row_factory=dict_row) as cur:
            cur.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
            cur.execute(sql.SQL('COMMENT ON SCHEMA {} IS {}').format(
                sql.Identifier(schema), sql.Literal(marker)))
            for name in TABLES:
                body = sql.SQL(_LAYOUT[name])
                if name == 'progress':
                    body += sql.SQL(', CHECK (query_name = {} AND run_generation = {} '
                                    'AND topic = {})').format(sql.Literal(query_name),
                                        sql.Literal(run_generation), sql.Literal(topic))
                elif name == 'stream_metrics':
                    body += sql.SQL(', FOREIGN KEY (query_name) REFERENCES {} '
                                    '(query_name)').format(sql.Identifier(schema, 'progress'))
                else:
                    body += sql.SQL(', FOREIGN KEY (query_name, topic, "partition") '
                                    'REFERENCES {} (query_name, topic, "partition")').format(
                                        sql.Identifier(schema, 'progress'))
                if name in ('stage_batch', 'received_records', 'stream_events'):
                    body += sql.SQL(", CHECK (record->>'gen' IS NOT NULL AND "
                                    "record->>'gen' = {})").format(sql.Literal(run_generation))
                cur.execute(sql.SQL('CREATE TABLE {} ({})').format(
                    sql.Identifier(schema, name), body))
            cur.execute(sql.SQL('INSERT INTO {} (query_name, run_generation, topic, '
                '"partition", start_offset, next_offset, commit_seq, status, '
                'window_us, horizon_us, future_tolerance_us, checkpoint_generation) '
                "VALUES (%s,%s,%s,0,%s,%s,0,'running',%s,%s,%s,%s)").format(
                    sql.Identifier(schema, 'progress')),
                (query_name, run_generation, topic, start_offset, start_offset,
                 window_us, horizon_us, future_tolerance_us, run_generation))
            namespace, relations = _catalog(cur, schema)
            store = StreamStore(schema, namespace['schema_oid'], namespace['owner'],
                                marker, {r['relname']: r['oid'] for r in relations},
                                query_name, run_generation, topic, 0, window_us,
                                horizon_us, future_tolerance_us)
            _check_owned(cur, store)
    return store


_RAW_COLUMNS = frozenset(('raw_key_b64', 'raw_value_b64', 'kafka_timestamp_ms',
                          'wire_payload_json', 'event_type', 'data_origin'))


def _validate_raw_metadata(record):
    present = _RAW_COLUMNS.intersection(record)
    if not present:
        return
    if present != _RAW_COLUMNS:
        raise ValueError('incomplete raw Kafka metadata')
    ms = record['kafka_timestamp_ms']
    _nonnegative(ms, 'Kafka timestamp milliseconds')
    if (type(record.get('kafka_ts_us')) is not int
            or ms * 1000 != record['kafka_ts_us']
            or record['data_origin'] != 'replay'):
        raise ValueError('invalid raw Kafka origin/timestamp')
    for name in ('wire_payload_json', 'event_type'):
        if record[name] is not None and not isinstance(record[name], str):
            raise ValueError('invalid raw Kafka metadata type')
    for name in ('raw_key_b64', 'raw_value_b64'):
        value = record[name]
        if value is None:
            continue
        if not isinstance(value, str):
            raise ValueError('invalid raw Kafka base64 type')
        try:
            decoded = base64.b64decode(value, validate=True)
        except (ValueError, binascii.Error):
            raise ValueError('invalid raw Kafka base64') from None
        # 비정규 padding과 pad bit까지 거부해 정확한 ASCII 표현을 보장한다.
        if base64.b64encode(decoded).decode('ascii') != value:
            raise ValueError('invalid raw Kafka base64 representation')


def _snapshot_records(records, store):
    # JSON 직렬화를 SQL 진입 전에 끝내고 원입력과 분리한다. 상충 재시도는 거부한다.
    unique = {}
    try:
        source = iter(records)
    except TypeError as exc:
        raise ValueError("records must be iterable") from exc
    for record in source:
        if not isinstance(record, dict) or 'offset' not in record:
            raise ValueError("record must be a normalized mapping")
        _nonnegative(record['offset'], 'offset')
        _validate_raw_metadata(record)
        try:
            encoded = json.dumps(record, sort_keys=True, allow_nan=False, ensure_ascii=False)
        except (TypeError, ValueError) as exc:
            raise ValueError("record must be JSON serializable") from exc
        previous = unique.get(record['offset'])
        if previous is not None and previous[0] != encoded:
            raise ValueError("conflicting records for a stage offset")
        unique[record['offset']] = (encoded, json.loads(encoded))
    rows = [unique[key][1] for key in sorted(unique)]
    classify_stream_batch(rows, run_generation=store.run_generation,
                          accepted_ids=set(), F_prev_us=None, max_event_time_us=None,
                          window_us=store.window_us,
                          horizon_us=store.horizon_us,
                          future_tolerance_us=store.future_tolerance_us)
    return rows


def stage_stream_records(connection: Connection, store: StreamStore, *, batch_id,
                         records) -> dict:
    """호출별 고유 요청 행 수를 반환한다. 재시도에도 같은 record만 허용한다."""
    _nonnegative(batch_id, 'batch_id')
    rows = _snapshot_records(records, store)
    _idle(connection)
    with connection.transaction():
        with connection.cursor(row_factory=dict_row) as cur:
            p = _locked_progress(cur, store)
            if _ledger(cur, store, batch_id) is not None:
                result = dict(status='already_committed', count=len(rows))
            else:
                if p['status'] == 'finalized':
                    raise ValueError("finalized generation rejects a new batch")
                end = p['end_offset_exclusive']
                if any(r['offset'] < p['next_offset'] or
                       (end is not None and r['offset'] >= end) for r in rows):
                    raise ValueError("stage offset outside remaining generation range")
                for row in rows:
                    key = (store.query_name, batch_id, store.topic, store.partition, row['offset'])
                    _execute(cur, store, """INSERT INTO {stage_batch}
                        (query_name, batch_id, topic, "partition", "offset", record, t_us, kafka_ts_us)
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                        (*key, Jsonb(row), row['t_us'], row['kafka_ts_us']))
                    match = _execute(cur, store, """SELECT record = %s AS matches
                        FROM {stage_batch} WHERE query_name = %s AND batch_id = %s
                        AND topic = %s AND "partition" = %s AND "offset" = %s""",
                        (Jsonb(row), *key)).fetchone()
                    if match is None or not match['matches']:
                        raise ValueError("conflicting persisted stage record")
                result = dict(status='staged', count=len(rows))
    return result


def _stage_rows(cur, store, batch_id):
    # 범위를 미리 필터링하지 않아 초과·다른 scope의 실제 stage도 실패시킨다.
    staged = _execute(cur, store, """SELECT * FROM {stage_batch}
        WHERE batch_id = %s ORDER BY "offset"
        """, (batch_id,)).fetchall()
    rows = []
    for r in staged:
        if (r['query_name'] != store.query_name
                or r['topic'] != store.topic or r['partition'] != store.partition
                or not isinstance(r['record'], dict)
                or r['record'].get('offset') != r['offset']):
            raise ValueError("stage scope/record mismatch")
        _nonnegative(r['offset'], 'offset')
        _validate_raw_metadata(r['record'])
        rows.append(r['record'])
    return rows


def _recompute(cur, store, windows):
    for start in sorted(windows):
        end = start + store.window_us
        fixed = _execute(cur, store, """SELECT 1 FROM {stream_metrics}
            WHERE query_name = %s AND window_start_us = %s AND finalized""",
            (store.query_name, start)).fetchone()
        if fixed is not None:
            raise ValueError("cannot alter an already finalized window")
        # 신규 수용분 삽입 뒤 저장된 전체 창을 SQL로 재집계한다.
        _execute(cur, store, """INSERT INTO {stream_metrics} AS target
            (query_name, window_start_us, window_end_us, metric, dim, value, finalized)
            SELECT %s, %s, %s, 'events', '', count(*), false
            FROM {stream_events} WHERE query_name = %s AND event_time_us >= %s AND event_time_us < %s
            UNION ALL
            SELECT %s, %s, %s, 'events_by_cat', category, count(*), false
            FROM {stream_events} WHERE query_name = %s AND event_time_us >= %s AND event_time_us < %s
            GROUP BY category
            ON CONFLICT (query_name, window_start_us, metric, dim)
            DO UPDATE SET value = EXCLUDED.value WHERE NOT target.finalized""",
            (store.query_name, start, end, store.query_name, start, end,
             store.query_name, start, end, store.query_name, start, end))


def commit_stream_batch(connection: Connection, store: StreamStore, *, batch_id,
                        driver_min, driver_max, driver_count) -> dict:
    """진행 잠금·독립 통계 검사·분류·재집계·장부를 단일 커밋으로 묶는다."""
    _nonnegative(batch_id, 'batch_id')
    _idle(connection)
    with connection.transaction():
        with connection.cursor(row_factory=dict_row) as cur:
            p = _locked_progress(cur, store)
            existing = _ledger(cur, store, batch_id)
            if existing is not None:
                result = dict(status='skipped', commit_seq=existing['commit_seq'])
            else:
                if p['status'] == 'finalized':
                    raise ValueError("finalized generation rejects a new batch")
                rows = _stage_rows(cur, store, batch_id)
                bounds = validate_stage_range(rows, run_generation=store.run_generation,
                    driver_min=driver_min, driver_max=driver_max, driver_count=driver_count,
                    next_offset=p['next_offset'])
                end = p['end_offset_exclusive']
                if end is not None and bounds['next_offset'] > end:
                    raise ValueError("batch exceeds captured generation end")
                ids = [r['eid'] for r in rows if not r['bad']]
                accepted_ids = {r['event_id'] for r in _execute(cur, store,
                    'SELECT event_id FROM {stream_events} WHERE query_name = %s '
                    'AND event_id = ANY(%s::text[])', (store.query_name, ids)).fetchall()}
                classified = classify_stream_batch(rows, run_generation=store.run_generation,
                    accepted_ids=accepted_ids, F_prev_us=p['boundary_us'],
                    max_event_time_us=p['max_event_time_us'], window_us=store.window_us,
                    horizon_us=store.horizon_us,
                    future_tolerance_us=store.future_tolerance_us)
                for row in rows:
                    _execute(cur, store, """INSERT INTO {received_records}
                        (query_name, topic, "partition", "offset",
                         classification, record, t_us, kafka_ts_us) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
                        (store.query_name, store.topic, store.partition,
                         row['offset'], classified['classifications'][row['offset']],
                         Jsonb(row), row['t_us'], row['kafka_ts_us']))
                for row in classified['accepted']:
                    _execute(cur, store, """INSERT INTO {stream_events}
                        (query_name, event_id, event_time_us, category,
                         topic, "partition", "offset", record) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
                        (store.query_name, row['eid'], row['t_us'], row['cat'],
                         store.topic, store.partition, row['offset'], Jsonb(row)))
                _recompute(cur, store, classified['affected_windows_us'])
                seq = p['commit_seq'] + 1
                _execute(cur, store, """UPDATE {progress} SET next_offset = %s,
                    max_event_time_us = %s, boundary_us = %s, commit_seq = %s WHERE query_name = %s""",
                    (bounds['next_offset'], classified['max_event_time_us'], classified['F_new_us'],
                     seq, store.query_name))
                if classified['accepted'] and classified['F_new_us'] is not None:
                    _execute(cur, store, """UPDATE {stream_metrics} SET finalized = true
                        WHERE query_name = %s AND NOT finalized
                        AND window_end_us <= %s""",
                        (store.query_name, classified['F_new_us']))
                _execute(cur, store, """INSERT INTO {batch_ledger}
                    (query_name, batch_id, commit_seq, topic, "partition",
                     lo, hi, "count", empty, f_prev_us, f_new_us)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (store.query_name, batch_id, seq, store.topic,
                     store.partition, bounds['lo'], bounds['hi'], bounds['count'],
                     bounds['count'] == 0, p['boundary_us'], classified['F_new_us']))
                result = dict(status='committed', commit_seq=seq, count=bounds['count'])
    return result


def _coverage(cur, store, p, end):
    ledger = _execute(cur, store, 'SELECT * FROM {batch_ledger} ORDER BY commit_seq').fetchall()
    offset, seq, boundary_us = p['start_offset'], 0, None
    for r in ledger:
        seq += 1
        if (r['query_name'] != store.query_name
                or r['topic'] != store.topic or r['partition'] != store.partition
                or r['commit_seq'] != seq or r['f_prev_us'] != boundary_us):
            raise ValueError("ledger identity/sequence/boundary_us discontinuity")
        if r['empty']:
            if r['count'] != 0 or r['lo'] is not None or r['hi'] is not None:
                raise ValueError("invalid empty ledger range")
        else:
            if (r['lo'] != offset or r['hi'] is None or r['hi'] < offset
                    or r['count'] != r['hi'] - offset + 1):
                raise ValueError("ledger gap/overlap/range mismatch")
            offset = r['hi'] + 1
        if offset > end:
            raise ValueError("ledger exceeds captured generation end")
        boundary_us = r['f_new_us']
    if seq != p['commit_seq'] or offset != p['next_offset'] or boundary_us != p['boundary_us']:
        raise ValueError("ledger/progress mismatch")
    return offset == end


def finalize_stream(connection: Connection, store: StreamStore, *,
                    end_offset_exclusive) -> dict:
    """호출자가 캡처한 종료 오프셋과 전체 장부를 대조한 뒤 창을 확정한다."""
    _nonnegative(end_offset_exclusive, 'end_offset_exclusive')
    _idle(connection)
    with connection.transaction():
        with connection.cursor(row_factory=dict_row) as cur:
            p = _locked_progress(cur, store)
            if p['status'] == 'finalized':
                # 원기획대로 재호출은 어떤 값도 쓰지 않는다.
                result = dict(status='already')
            else:
                end = p['end_offset_exclusive']
                if end is not None and end != end_offset_exclusive:
                    raise ValueError("captured generation end mismatch")
                if end_offset_exclusive < p['next_offset']:
                    raise ValueError("captured generation end precedes committed progress")
                if end is None:
                    _execute(cur, store, """UPDATE {progress} SET end_offset_exclusive = %s
                        WHERE query_name = %s""", (end_offset_exclusive, store.query_name))
                if not _coverage(cur, store, p, end_offset_exclusive):
                    result = dict(status='not_ready')
                else:
                    boundary_us = p['boundary_us']
                    if p['max_event_time_us'] is not None:
                        last_end = (p['max_event_time_us'] // store.window_us + 1) * store.window_us
                        boundary_us = last_end if boundary_us is None else max(boundary_us, last_end)
                    _execute(cur, store, """UPDATE {stream_metrics} SET finalized = true
                        WHERE query_name = %s AND NOT finalized""", (store.query_name,))
                    _execute(cur, store, """UPDATE {progress} SET boundary_us = %s,
                        status = 'finalized' WHERE query_name = %s""", (boundary_us, store.query_name))
                    result = dict(status='finalized')
    return result



def begin_stream_start(connection, store, *, manifest_identity, checkpoint_identity,
                       spark_metadata_present, checkpoint_last_batch, now_us,
                       checkpoint_offsets_batch0_present=False) -> dict:
    """실제 serving 상태를 잠금 아래 판정하고 intent COMMIT 뒤에만 반환한다."""
    from ingest.stream_checkpoint import (CheckpointHoldError, _hold, _int64,
                                         evaluate_checkpoint_start)
    if not _int64(now_us) or connection.autocommit is not True:
        _hold()
    try:
        _idle(connection)
    except ValueError:
        _hold()
    with connection.transaction():
        with connection.cursor(row_factory=dict_row) as cur:
            try:
                p = _locked_progress(cur, store)
            except (ValueError, RuntimeError):
                raise CheckpointHoldError("checkpoint start HOLD") from None
            if p.get('status') not in ('running', 'finalized'):
                _hold()
            intent = p.get('start_intent_us')
            # 새 열이 없는 기존 스키마를 빈 최초 상태로 오인하지 않는다.
            if 'start_intent_us' not in p or (intent is not None and not _int64(intent)):
                _hold()
            serving_identity = dict(run_generation=p['run_generation'],
                query_name=p['query_name'], topic=p['topic'], start_offset=p['start_offset'],
                serving_schema_oid=store.schema_oid,
                checkpoint_generation=p.get('checkpoint_generation'))
            summary = _execute(cur, store, """SELECT count(*) AS ledger_count,
                max(batch_id) AS last_batch, min(commit_seq) AS first_seq,
                max(commit_seq) AS last_seq FROM {batch_ledger}""").fetchone()
            events = _execute(cur, store,
                'SELECT EXISTS (SELECT 1 FROM {stream_events}) AS present').fetchone()
            if summary is None or events is None or type(events.get('present')) is not bool:
                _hold()
            count = summary['ledger_count']
            if (not _int64(count) or not _int64(p['commit_seq'])
                    or count != p['commit_seq']
                    or (count == 0 and (summary['last_batch'] is not None
                        or summary['first_seq'] is not None or summary['last_seq'] is not None))
                    or (count > 0 and (summary['first_seq'] != 1
                        or summary['last_seq'] != count))):
                _hold()
            # 기존 장부의 scope·연속 진행 검사도 재사용한다. 없는 상태는 보정하지 않는다.
            try:
                _coverage(cur, store, p, p['next_offset'])
            except (ValueError, TypeError):
                raise CheckpointHoldError("checkpoint start HOLD") from None
            decision = evaluate_checkpoint_start(manifest_identity=manifest_identity,
                serving_identity=serving_identity, checkpoint_identity=checkpoint_identity,
                start_intent=intent is not None,
                spark_metadata_present=spark_metadata_present,
                ledger_last_batch=summary['last_batch'],
                checkpoint_last_batch=checkpoint_last_batch,
                ledger_empty=count == 0, stream_events_empty=not events['present'],
                finalized=p['status'] == 'finalized',
                checkpoint_offsets_batch0_present=checkpoint_offsets_batch0_present)
            if intent is None:
                _execute(cur, store, """UPDATE {progress} SET start_intent_us = %s
                    WHERE query_name = %s""", (now_us, store.query_name))
                intent = now_us
            result = dict(decision=decision, start_intent_us=intent)
    # transaction 문맥 종료가 실제 COMMIT이다. COMMIT/rollback 예외는 전파된다.
    _idle(connection)
    return result
