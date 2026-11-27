"""G1 리더→분류→디스크 정렬 세션→typed 출력과 기존 단일 포인터 게시를 연결한다.

실제 dbt/접속·자원·소유 수명은 호출자가 관리한다. 이 모듈은 비밀값을
읽지 않으며 원문 호스트는 비공개 bronze 이외 출력·진단에 넣지 않는다.
"""
from collections import Counter
from datetime import date, datetime
import hashlib
import json
from pathlib import Path
import re
import sqlite3

import pyarrow as pa
import pyarrow.parquet as pq

from .request_reader import iter_request_records, source_sha256
from .request_sessions import assign_inactivity_sessions

DATASET = 'generalization_run'
COMMON_SCHEMA = pa.schema([
    ('source_id', pa.string()), ('event_id', pa.string()),
    ('event_ts_utc', pa.timestamp('us', tz='UTC')), ('event_date', pa.date32()),
    ('actor_id', pa.string()), ('session_key', pa.string()),
    ('action', pa.string()), ('object_id', pa.string()),
    ('amount', pa.decimal128(38, 6)), ('quantity', pa.decimal128(38, 6)),
    ('attributes_json', pa.string()), ('quality_flags', pa.list_(pa.string())),
    ('data_origin', pa.string()),
])
BRONZE_SCHEMA = pa.schema([
    ('source_file_id', pa.string()), ('source_record_no', pa.int64()),
    ('event_id', pa.string()), ('event_date', pa.date32()), ('raw_line', pa.string()),
])
QUARANTINE_SCHEMA = pa.schema([
    ('source_file_id', pa.string()), ('source_record_no', pa.int64()),
    ('event_id', pa.string()), ('reason', pa.string()),
])


def _partition(source_id):
    """경로 이름은 검증된 소스 식별자만 받고 원문 입력을 오류에 싣지 않는다."""
    if type(source_id) is not str or re.fullmatch(r'[a-z_][a-z0-9_]{0,62}', source_id) is None:
        raise ValueError('source_id: 잘못된 소스 식별자')
    return 'source_id=' + source_id


class _Writer:
    """고정 크기 행 그룹으로 쓰고 빈 출력도 같은 명시 schema로 보존한다."""
    def __init__(self, path, schema):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.schema = schema
        self.writer = pq.ParquetWriter(path, schema, compression='zstd')
        self.buffer = []
        self.count = 0

    def add(self, row):
        self.buffer.append(row)
        self.count += 1
        if len(self.buffer) >= 4096:
            self.flush()

    def flush(self):
        if self.buffer:
            self.writer.write_table(pa.Table.from_pylist(self.buffer, schema=self.schema))
            self.buffer.clear()

    def close(self):
        try:
            self.flush()
        finally:
            self.writer.close()


def prepare_request_run(backend, source_path, contract, run_id, *, scratch,
                        expected_sha256=None, utc_start=None, utc_end=None,
                        demo_window: tuple[date, date] | None = None):
    """모든 입력을 소비·CRC 확인한 뒤만 게시 가능한 신규 staging 결과를 반환한다.

    bronze는 정상 원문 한 줄을 그대로, 격리는 불변 raw의 물리 레코드 참조를
    보존한다. 기본 모드에서 둘의 합은 원본 전 레코드다. SQLite는 private scratch에서만
    쓰며 공통 이벤트의 해시 식별자만 정렬한다. lake 디렉터리 직접 탐색은 없다.

    NASA demo_window는 UTC 날짜 [start, end)의 명시적 opt-in 선택이다.
    정상 범위 밖 행만 제외하며 기존 utc_start/utc_end의 품질 판정은 유지한다.
    demo의 source_records는 선택 분모이며 scanned_source_records는 전체 물리 행수다.
    """
    from .contracts import validate_contract
    checked = validate_contract(contract)
    if checked['log_type'] != 'request':
        raise ValueError('log_type: request가 필요합니다')
    # Reject invalid opt-ins before reading input or creating any staging/scratch.
    # datetime is a date subclass, but this API deliberately accepts date only.
    if demo_window is not None:
        if (type(demo_window) is not tuple or len(demo_window) != 2 or
                any(type(bound) is not date for bound in demo_window) or
                demo_window[0] >= demo_window[1]):
            raise ValueError('demo_window: expected two dates with start < end')
        if checked['source_id'] != 'nasa_http':
            raise ValueError('demo_window: only nasa_http is supported')
    file_sha = source_sha256(source_path)
    if expected_sha256 is not None and file_sha != expected_sha256:
        raise ValueError('input: 원본 SHA256 불일치')
    stage = backend.staging_dir(DATASET, _partition(checked['source_id']), run_id, exclusive=True)
    scratch = Path(scratch)
    scratch.mkdir(mode=0o700, parents=True, exist_ok=False)
    database = scratch / 'request-sort.sqlite'
    writers = []
    connection = None
    scanned = excluded = total = accepted = rejected = silver_count = 0
    reasons = Counter()
    date_counts = Counter()
    try:
        bronze = _Writer(stage / 'bronze/records.parquet', BRONZE_SCHEMA)
        writers.append(bronze)
        quarantine = _Writer(stage / 'quarantine/records.parquet', QUARANTINE_SCHEMA)
        writers.append(quarantine)
        connection = sqlite3.connect(database)
        connection.execute('PRAGMA temp_store=FILE')
        connection.execute('PRAGMA cache_size=-8192')
        connection.execute('CREATE TABLE events (actor TEXT NOT NULL, ts TEXT NOT NULL, id TEXT PRIMARY KEY, payload TEXT NOT NULL)')
        for record in iter_request_records(source_path, checked, utc_start=utc_start, utc_end=utc_end):
            scanned += 1
            if record['record_no'] != scanned:
                raise ValueError('input: 물리 레코드 순번 누락 또는 중복')
            if record['accepted']:
                row = record['common']
                if row['data_origin'] != 'real' or row['source_id'] != checked['source_id']:
                    raise ValueError('input: 소스 또는 data_origin 불일치')
                # Select only fully valid normals, after the reader's existing
                # quality checks. Never reinterpret malformed/rejected records.
                if demo_window is not None and not (demo_window[0] <= row['event_date'] < demo_window[1]):
                    excluded += 1
                    continue
            # Selection changes the quality denominator, never the physical
            # ordinal or SHA-derived identity. Continue scanning through EOF.
            total += 1
            identity = dict(source_file_id=file_sha, source_record_no=scanned, event_id=record['event_id'])
            if not record['accepted']:
                rejected += 1
                reasons[record['reason']] += 1
                quarantine.add(dict(identity, reason=record['reason']))
                continue
            accepted += 1
            bronze.add(dict(identity, event_date=row['event_date'], raw_line=record['bronze']['raw_line']))
            connection.execute('INSERT INTO events VALUES (?, ?, ?, ?)',
                (row['actor_id'] or '', row['event_ts_utc'].isoformat(), row['event_id'],
                 json.dumps(row, ensure_ascii=False, default=str, separators=(',', ':'))))
        connection.commit()
        # 정상 EOF 뒤 원본 해시까지 다시 결속한다. 손상/입력변경은 게시 전 거부다.
        if (source_sha256(source_path) != file_sha or total != accepted + rejected or
                scanned != total + excluded):
            raise ValueError('input: 원본 보존 또는 행수 정합 실패')
        if not total or rejected / total > checked['quality']['block_if_quarantine_ratio_over']:
            raise ValueError('quality: 격리 비율 게시 한도 초과 또는 빈 입력')
        def sorted_rows():
            """디스크 정렬 cursor에서 한 행씩 typed 값을 복원한다."""
            for (payload,) in connection.execute('SELECT payload FROM events ORDER BY actor, ts, id'):
                row = json.loads(payload)
                row['event_ts_utc'] = datetime.fromisoformat(row['event_ts_utc'])
                row['event_date'] = date.fromisoformat(row['event_date'])
                yield row
        silver_writers = {}
        session_rows = (assign_inactivity_sessions(sorted_rows(), checked)
                        if checked['session']['mode'] == 'inactivity' else sorted_rows())
        for row in session_rows:
            key = row['event_date'].isoformat()
            if key not in silver_writers:
                writer = _Writer(stage / 'silver' / (key + '.parquet'), COMMON_SCHEMA)
                silver_writers[key] = writer
                writers.append(writer)
            typed = dict(row)
            typed['attributes_json'] = json.dumps(typed.pop('attributes'), ensure_ascii=False, separators=(',', ':'))
            silver_writers[key].add(typed)
            date_counts[key] += 1
            silver_count += 1
        if accepted != silver_count or connection.total_changes != accepted:
            raise ValueError('silver: 원본 공통 행 보존 실패')
    finally:
        # 실패 출력은 게시하지 않고 보존한다. writer와 scratch DB는 항상 닫는다.
        try:
            for writer in writers:
                writer.close()
        finally:
            if connection is not None:
                connection.close()
    result = dict(source_file_id=file_sha, source_records=total, bronze_rows=accepted,
        quarantine_rows=rejected, silver_rows=silver_count, quarantine_reasons=dict(reasons),
        event_date_rows=dict(sorted(date_counts.items())), staging_dir=str(stage),
        raw_sha_preserved=True, source_count_equal_bronze_plus_quarantine=True,
        source_id=checked['source_id'], run_id=run_id,
        raw_host_only_in_private_raw_and_bronze=True, sqlite_connection_closed=True)
    # Keep the default manifest shape unchanged; demo summaries explicitly
    # distinguish full-source scanning from the selected quality denominator.
    if demo_window is not None:
        result.update(demo_window=[bound.isoformat() for bound in demo_window],
                      scanned_source_records=scanned, excluded_rows=excluded)
    with (stage / 'input-summary.json').open('x', encoding='utf-8') as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
    return result


def publish_request_run(backend, source_id, run_id, *, test_nodes, expected_test_ids,
                        lock, _hooks=None):
    """선택한 실제 dbt 검사 집합 전부 PASS인 경우에만 기존 원자 게시 API를 부른다."""
    nodes = list(test_nodes)
    expected = set(expected_test_ids)
    actual = [node.get('unique_id') for node in nodes]
    if (not expected or len(actual) != len(set(actual)) or set(actual) != expected or
            any(node.get('status') != 'pass' for node in nodes)):
        raise ValueError('dbt: 선택 검사 전체 PASS 증거가 없어 게시를 거부합니다')
    return backend.publish(DATASET, _partition(source_id), run_id, lock=lock, _hooks=_hooks)
