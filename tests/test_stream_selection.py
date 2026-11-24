"""합성 Parquet만 사용: physicalParquetFS=true, nativeServices=false.

공개 snapshot/lease와 SDK·시계·wait·종료관측만 더블이다.
실제 public snapshot의 원본 검증 성공이나 native RSS를 주장하지 않는다.
실패한 fixture 및 journal은 삭제하지 않는다.
"""
import copy
from contextlib import contextmanager
from dataclasses import replace
from datetime import date
import hashlib
import inspect
import os
from pathlib import Path
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingest.bronze_output import _BRONZE_SCHEMA, _ORIGINAL_FIELDS
from ingest.fault_identity import input_fingerprint
from ingest.identity import source_event_id
from ingest.stream_capture import validate_captured_offsets
from ingest.stream_controller import run_interval_producer
from ingest.stream_manifest import read_producer_manifest
from ingest.stream_wire import parse_kafka_record
from lake_io import bronze_runs
from lake_io.bronze_runs import (BronzeChecks, BronzeFile, BronzeOutput,
                                 BronzeRun, BronzeSnapshot)
from test_stream_producer import StrictJVM, GEN, TOPIC

SCRATCH = Path('/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch')
SOURCE = 'a' * 64
DAY_US = 86_400_000_000
PARTS = ('event_date=1970-01-01', 'event_date=1970-01-02')
DTO_KEYS = {'event_id', 'session_key', 'original_event_ts', 'original_us',
            'event_type', 'category_id', 'price'}


def api():
    from ingest.stream_selection import prepare_bronze_interval
    return prepare_bronze_interval


def raw(number, when, **changes):
    row = dict(event_time=when, event_type='view', product_id=' 007 ',
               category_id=' 001 ', category_code='', brand='', price=' +001.2300 ',
               user_id=' 사용자 ', user_session=' 세션 ', source_file_id=SOURCE,
               source_record_no=number, source_event_id=source_event_id(SOURCE, number),
               event_date=date.fromisoformat(when[:10]))
    row.update(changes)
    return row


class LeasedPath(type(Path())):
    # Parquet 경로를 Arrow에 전달할 때도 공개 lease가 살아 있어야 한다.
    def __new__(cls, value, lease):
        result = super().__new__(cls, value)
        result.lease = lease
        return result

    def __init__(self, value, lease):
        super().__init__(value)
        self.lease = lease

    def __str__(self):
        assert self.lease.held, 'file path used outside public reading lease'
        self.lease.path_uses += 1
        value = super().__str__()
        self.lease.used_paths.append(value)
        return value


class SnapshotLease:
    def __init__(self, backend, snapshot):
        self.backend, self.snapshot = backend, snapshot
        self.held = False
        self.calls, self.releases, self.path_uses = [], 0, 0
        self.used_paths = []

    @contextmanager
    def reading(self, backend, reader_id, source_file_id, *, verify=True):
        assert backend is self.backend
        assert reader_id == 'selection-B' and source_file_id == SOURCE
        assert verify is True and not self.held
        self.calls.append((reader_id, source_file_id, verify))
        self.held = True
        try:
            yield self.snapshot
        finally:
            self.held = False
            self.releases += 1


class Case:
    def __init__(self, root, monkeypatch, *, rows=None, schema=None, declared_rows=None):
        self.root, self.backend = root, object()
        self.originals = rows or [
            [raw(1, '1970-01-01 23:59:59 UTC'),
             raw(2, '1970-01-01 00:00:00 UTC')],
            [raw(3, '1970-01-02 00:00:01 UTC'),
             raw(4, '1970-01-02 00:00:00 UTC', category_id=' \t '),
             raw(5, '1970-01-02 00:00:00 UTC', price='0001.20')]]
        outputs, paths = [], []
        for index, records in enumerate(self.originals):
            path = root / ('owned-%s.parquet' % index)
            pq.write_table(pa.Table.from_pylist(records, schema=schema or _BRONZE_SCHEMA),
                           path, row_group_size=1, compression=None)
            payload = path.read_bytes()
            item = BronzeFile(path.name, len(payload), hashlib.sha256(payload).hexdigest())
            outputs.append(BronzeOutput('bronze_real', PARTS[index], 'Version_B',
                                         (item,), len(records) if declared_rows is None
                                         else declared_rows[index]))
            paths.append((path,))
        total = sum(o.rows for o in outputs)
        run = BronzeRun('synthetic-selection-B', SOURCE, tuple(outputs), total, 0,
                        BronzeChecks(total, True, True, True, True), True)
        self.snapshot = BronzeSnapshot(run, tuple(paths))
        self.lease = SnapshotLease(self.backend, self.snapshot)
        self.paths = paths
        self.bind(monkeypatch)

    def bind(self, monkeypatch):
        snapshot = self.snapshot
        self.lease.snapshot = replace(snapshot, files=tuple(
            tuple(LeasedPath(p, self.lease) for p in group) for group in snapshot.files))
        # 선택기가 직접 import한 공개 별칭도 같은 공개 함수 더블로 바꾼다.
        monkeypatch.setattr(bronze_runs, 'reading_bronze_snapshot', self.lease.reading)
        import ingest.stream_selection as selection_module
        if hasattr(selection_module, 'reading_bronze_snapshot'):
            monkeypatch.setattr(selection_module, 'reading_bronze_snapshot', self.lease.reading)

    def manifest(self):
        return [[o.dataset, o.partition, o.version, f.path, f.sha256]
                for o in self.snapshot.run.outputs if o.dataset == 'bronze_real'
                for f in o.files]

    def arguments(self):
        return dict(reader_id='selection-B', source_file_id=SOURCE,
                    bronze_run_id='synthetic-selection-B',
                    time_range_original_us=[DAY_US - 1_000_000, DAY_US + 1_000_000],
                    expected_versions={p: 'Version_B' for p in PARTS},
                    expected_input_fingerprint=input_fingerprint(self.manifest()),
                    max_selected_rows=10, max_selected_bytes=100_000, batch_rows=1)

    def prepare(self, **changes):
        arguments = self.arguments()
        arguments.update(changes)
        return api()(self.backend, **arguments)


@pytest.fixture
def owned():
    assert Path(os.environ['TMPDIR']) == SCRATCH
    root = Path(tempfile.mkdtemp(prefix='s5-selection-B-', dir=os.environ['TMPDIR']))
    print('OWNED_FIXTURE', root, 'physicalParquetFS=true nativeServices=false')
    return root


@pytest.fixture
def case(owned, monkeypatch):
    return Case(owned, monkeypatch)


def reject(case, **changes):
    yielded = []
    with pytest.raises((ValueError, TypeError, OSError, RuntimeError)):
        with case.prepare(**changes) as selection:
            yielded.append(selection)
    assert yielded == []
    assert not case.lease.held
    assert case.lease.releases == len(case.lease.calls)


def test_explicit_public_api():
    names = ('backend reader_id source_file_id bronze_run_id time_range_original_us '
             'expected_versions expected_input_fingerprint max_selected_rows '
             'max_selected_bytes batch_rows').split()
    parameters = inspect.signature(api()).parameters
    assert list(parameters) == names
    assert all(p.default is inspect.Parameter.empty for p in parameters.values())
    assert all(parameters[n].kind is inspect.Parameter.KEYWORD_ONLY for n in names[1:])


def test_real_parquet_selection_halfopen_sort_metadata_copies(case):
    expected = sorted([case.originals[0][0], *case.originals[1][1:]],
                      key=lambda r: (r['event_time'], r['source_event_id']))
    with case.prepare() as selection:
        assert case.lease.held and case.lease.path_uses > 0
        rows = list(selection.rows)
        events = list(selection.selected_events)
        ids = [r['source_event_id'] for r in expected]
        assert [r['event_id'] for r in rows] == ids
        assert [r['original_us'] for r in rows] == [DAY_US - 1_000_000, DAY_US, DAY_US]
        assert all(set(r) == DTO_KEYS for r in rows)
        assert events == [dict(source_event_id=e, original_us=u)
                          for e, u in zip(ids, [DAY_US - 1_000_000, DAY_US, DAY_US])]
        metadata = dict(source_file_id=SOURCE, bronze_run_id='synthetic-selection-B',
                        dataset='bronze_real', partitions=[dict(partition=p,
                        version='Version_B', rows=n) for p, n in zip(PARTS, (2, 3))],
                        input_fingerprint=input_fingerprint(case.manifest()),
                        time_range_original_us=[DAY_US - 1_000_000, DAY_US + 1_000_000],
                        order='original_us,source_event_id', selected_count=3,
                        selected_ids_sha256=hashlib.sha256('\n'.join(sorted(ids)).encode()).hexdigest())
        assert selection.t0_us == DAY_US - 1_000_000
        assert selection.source_range == metadata and len(metadata) == 9
        assert list(selection.manifest_rows) == case.manifest()
        assert {r['price'] for r in rows} == {' +001.2300 ', '0001.20'}
        assert [r['category_id'] for r in rows].count(None) == 1
        rows[0]['event_id'] = 'mutated'
        events[0]['source_event_id'] = 'mutated'
        external = selection.source_range
        external['partitions'][0]['rows'] = 999
        external['time_range_original_us'][0] = 0
        manifest = selection.manifest_rows
        manifest[0][0] = 'mutated'
        assert selection.source_range == metadata
        assert list(selection.manifest_rows) == case.manifest()
        assert list(selection.rows)[0]['event_id'] == ids[0]
        assert list(selection.selected_events)[0]['source_event_id'] == ids[0]
        saved_rows, saved_events = selection.rows, selection.selected_events
        started_rows, started_events = iter(selection.rows), iter(selection.selected_events)
        next(started_rows); next(started_events)
    assert not case.lease.held and case.lease.releases == 1
    for iterable in (saved_rows, saved_events):
        with pytest.raises((ValueError, RuntimeError)):
            iter(iterable)
    for iterator in (started_rows, started_events):
        with pytest.raises((ValueError, RuntimeError)):
            next(iterator)


def test_two_selected_events_real_controller_wire_journal_capture(case):
    # 양쪽 partition 전체를 읽되 첫날 원행은 모두 범위 밖이다.
    jvm, waits, captures = StrictJVM(), [], []
    jvm.expected_ack_timeout, jvm.expected_close_timeout = 37, 43
    base_send = jvm.send
    def send(record):
        assert case.lease.held
        return base_send(record)
    jvm.send = send
    journal = case.root / 'producer_manifest.jsonl'
    with case.prepare(time_range_original_us=[DAY_US - 1, DAY_US + 1]) as selection:
        events = list(selection.selected_events)
        assert len(events) == 2 and selection.t0_us == DAY_US
        header = dict(kind='header', version=1, run_generation=GEN, topic=TOPIC,
                      partition=0, start_offset=41, mode='interval', T0_us=10_000_001,
                      t0_us=selection.t0_us, num=3, den=1, fault_config={},
                      source_range=selection.source_range)
        def capture():
            assert case.lease.held and jvm.trace[-1] == ('close',)
            assert read_producer_manifest(str(journal))['ack_offsets'] == [41, 42]
            captures.append(True)
            return dict(end_offset_exclusive=43, captured_by='synthetic observation',
                        captured_at_us=20_000_007)
        result = run_interval_producer(
            jvm, manifest_path=str(journal), header=header,
            manifest_rows=selection.manifest_rows, selected_events=selection.selected_events,
            rows=selection.rows, replay_batch_id='selection-B',
            attempt_metadata=lambda seq: dict(event_id=events[seq]['source_event_id'],
                                               fault_kind='none'),
            wait_until_us=waits.append, clock_us=lambda: waits[-1] + 7,
            producer_options=dict(bootstrap_servers='127.0.0.1:19092', request_timeout_ms=17,
                                  delivery_timeout_ms=29, ack_timeout_ms=37, close_timeout_ms=43),
            capture_end=capture)
        assert result['sender'] == dict(attempt_count=2, ack_count=2, last_ack_offset=42)
        assert case.lease.held
    assert case.lease.releases == 1 and captures == [True]
    assert waits == [10_000_001, 10_000_001]
    parsed = [parse_kafka_record(topic=TOPIC, partition=0, offset=41 + seq,
              key=record[2], value=record[3], kafka_timestamp_ms=10_000,
              expected_generation=GEN) for seq, record in enumerate(jvm.sent)]
    assert all(not r.bad for r in parsed)
    assert [r.payload['event_id'] for r in parsed] == [e['source_event_id'] for e in events]
    assert {r.payload['price'] for r in parsed} == {' +001.2300 ', '0001.20'}
    assert [r.payload['category_id'] for r in parsed].count(None) == 1
    assert all(r.payload['original_event_ts'] == '1970-01-02 00:00:00 UTC' for r in parsed)
    summary = read_producer_manifest(str(journal))
    assert summary['capture_complete'] and result['manifest'] == summary
    gate = validate_captured_offsets(start_offset=41, end_offset_exclusive=43,
                                    classified_offsets=iter((41, 42)),
                                    acknowledged_offsets=iter(summary['ack_offsets']))
    assert gate['acked_record_count'] == 2 and gate['stored_without_ack'] == 0


@pytest.mark.parametrize('changes', [
    {'source_file_id': 'A' * 64}, {'source_file_id': 'a' * 63},
    {'expected_input_fingerprint': 'B' * 64},
    {'time_range_original_us': [False, 1]}, {'time_range_original_us': [0, True]},
    {'time_range_original_us': [0, 1 << 63]}, {'time_range_original_us': [1, 1]},
    {'time_range_original_us': [2, 1]}, {'time_range_original_us': [0, 1.0]},
    {'time_range_original_us': [0]},
    {'expected_versions': {PARTS[0]: 'Version_B'}},
    {'expected_versions': {**dict.fromkeys(PARTS, 'Version_B'), 'event_date=1970-01-03': 'v'}},
    {'expected_versions': {'event_date=1970-1-01': 'Version_B', PARTS[1]: 'Version_B'}},
    {'max_selected_rows': True}, {'max_selected_rows': 0},
    {'max_selected_bytes': False}, {'max_selected_bytes': -1},
    {'batch_rows': True}, {'batch_rows': 0}, {'batch_rows': 1.5},
])
def test_invalid_arguments_fail_before_snapshot(case, changes):
    reject(case, **changes)
    assert case.lease.calls == []


@pytest.mark.parametrize('fault', ['run', 'source', 'version', 'fingerprint', 'unchecked',
                                   'checks', 'file_groups', 'file_count', 'path', 'dataset'])
def test_snapshot_mismatch_before_any_parquet_open(case, monkeypatch, fault):
    snapshot, run = case.snapshot, case.snapshot.run
    changes = {}
    if fault == 'run': run = replace(run, run_id='other-run')
    elif fault == 'source': run = replace(run, source_file_id='b' * 64)
    elif fault == 'version': changes['expected_versions'] = dict.fromkeys(PARTS, 'other')
    elif fault == 'fingerprint': changes['expected_input_fingerprint'] = 'b' * 64
    elif fault == 'unchecked': run = replace(run, row_total_verified=False)
    elif fault == 'checks': run = replace(run, checks=replace(run.checks, crc_ok=False))
    elif fault == 'file_groups': snapshot = replace(snapshot, files=snapshot.files[:1])
    elif fault == 'file_count': snapshot = replace(snapshot, files=((), snapshot.files[1]))
    elif fault == 'path':
        snapshot = replace(snapshot, files=((case.root / 'unlisted.parquet',), snapshot.files[1]))
    elif fault == 'dataset':
        run = replace(run, outputs=(replace(run.outputs[0], dataset='quarantine_bronze_split'),
                                   run.outputs[1]))
    case.snapshot = replace(snapshot, run=run)
    case.bind(monkeypatch)
    reject(case, **changes)
    assert case.lease.path_uses == 0


@pytest.mark.parametrize('fault', ['type', 'nullable', 'missing', 'extra', 'rows', 'tail', 'late_page'])
def test_physical_schema_rows_and_corruption_fail_before_selection(owned, monkeypatch, fault):
    schema = _BRONZE_SCHEMA
    if fault == 'type': schema = schema.set(schema.get_field_index('source_record_no'),
                                            pa.field('source_record_no', pa.int32(), nullable=False))
    elif fault == 'nullable': schema = schema.set(0, schema.field(0).with_nullable(True))
    elif fault == 'missing': schema = pa.schema(list(schema)[:-1])
    elif fault == 'extra': schema = schema.append(pa.field('unexpected', pa.string()))
    case = Case(owned, monkeypatch, schema=schema,
                declared_rows=(2, 4) if fault == 'rows' else None)
    if fault == 'tail':
        path = case.paths[1][0]
        content = path.read_bytes()
        path.write_bytes(content[:-12])
    elif fault == 'late_page':
        # footer는 유효하게 두고 마지막 row group의 실제 data page만 손상한다.
        path = case.paths[1][0]
        with pq.ParquetFile(path) as parquet:
            offset = parquet.metadata.row_group(2).column(0).data_page_offset
        payload = bytearray(path.read_bytes())
        payload[offset:offset + 16] = b'\xff' * 16
        path.write_bytes(payload)
    reject(case)
    assert case.lease.releases == 1


@pytest.mark.parametrize('fault', ['date', 'partition', 'source', 'recordno', 'id',
                                   'duplicate', 'time', 'dto'])
def test_invalid_rows_even_outside_range_fail_before_selection(owned, monkeypatch, fault):
    first = raw(1, '1970-01-01 00:00:00 UTC')  # 범위 밖도 검증한다.
    if fault == 'date': first['event_date'] = date(1970, 1, 2)
    elif fault == 'partition':
        first.update(event_time='1970-01-02 00:00:00 UTC', event_date=date(1970, 1, 2))
    elif fault == 'source': first['source_file_id'] = 'b' * 64
    elif fault == 'recordno': first['source_record_no'] = 0
    elif fault == 'id': first['source_event_id'] = SOURCE + ':1'
    elif fault == 'time': first['event_time'] = '1970-01-01T00:00:00Z'
    # 선택된 행의 DTO 결함도 with 진입 전에 검증해야 한다.
    selected = raw(2, '1970-01-02 00:00:00 UTC',
                   user_session='' if fault == 'dto' else ' 세션 ')
    rows = [[first], [selected]]
    if fault == 'duplicate': rows[1].append(copy.deepcopy(selected))
    case = Case(owned, monkeypatch, rows=rows)
    reject(case)
    assert case.lease.releases == 1


@pytest.mark.parametrize('changes', [
    {'time_range_original_us': [DAY_US - 1, DAY_US]},
    {'max_selected_rows': 2}, {'max_selected_bytes': 1},
])
def test_empty_or_selected_cap_failure_never_yields(case, changes):
    if 'time_range_original_us' in changes:
        changes['expected_versions'] = {PARTS[0]: 'Version_B'}
    reject(case, **changes)


def test_selected_raw_utf8_cap_boundary(case):
    selected = [case.originals[0][0], *case.originals[1][1:]]
    logical_bytes = sum(len(r[name].encode('utf-8')) for r in selected
                        for name in _ORIGINAL_FIELDS)
    with case.prepare(max_selected_rows=3, max_selected_bytes=logical_bytes) as selection:
        assert len(list(selection.rows)) == 3
    reject(case, max_selected_bytes=logical_bytes - 1)


def test_caller_exception_preserved_and_public_lease_released(case):
    failure = RuntimeError('owned caller failure')
    with pytest.raises(RuntimeError) as caught:
        with case.prepare() as selection:
            assert case.lease.held
            saved = iter(selection.rows)
            next(saved)
            raise failure
    assert caught.value is failure
    assert not case.lease.held and case.lease.releases == 1
    with pytest.raises((ValueError, RuntimeError)):
        next(saved)


def test_unrequested_and_quarantine_paths_are_never_opened(case, monkeypatch):
    run = case.snapshot.run
    extra = BronzeOutput('quarantine_bronze_split', 'reason=synthetic', 'Version_Q',
                         (BronzeFile('not-created-quarantine.parquet', 1, 'b' * 64),), 1)
    # 경로는 snapshot이 제공하지만 존재하지 않는다. 선택기는 요청 파일만 연다.
    run = replace(run, outputs=run.outputs + (extra,), quarantine_rows=1,
                  checks=replace(run.checks, source_records=run.checks.source_records + 1))
    case.snapshot = replace(case.snapshot, run=run, files=case.snapshot.files + (
        (case.root / 'not-created-quarantine.parquet',),))
    case.bind(monkeypatch)
    manifest = [[o.dataset, o.partition, o.version, f.path, f.sha256]
                for o in run.outputs if o.partition == PARTS[1] for f in o.files]
    with case.prepare(time_range_original_us=[DAY_US, DAY_US + 1],
                      expected_versions={PARTS[1]: 'Version_B'},
                      expected_input_fingerprint=input_fingerprint(manifest)) as selection:
        assert len(list(selection.rows)) == 2
        assert selection.manifest_rows == manifest
    assert set(case.lease.used_paths) == {str(case.paths[1][0])}


@pytest.mark.parametrize('literal', [' NULL ', 'NULL'])
def test_literal_null_category_is_preserved(owned, monkeypatch, literal):
    # DIM-r2 oracle 정정: SQL NULL/빈값/공백만 결측이며 문자열 NULL은 원문이다.
    # whitespace→None은 위 selection/controller 정상 시험에서 이미 검증한다.
    case = Case(owned, monkeypatch, rows=[
        [raw(1, '1970-01-01 00:00:00 UTC')],
        [raw(2, '1970-01-02 00:00:00 UTC', category_id=literal)]])
    with case.prepare(time_range_original_us=[DAY_US - 1, DAY_US + 1]) as selection:
        rows = list(selection.rows)
        assert len(rows) == 1 and rows[0]['category_id'] == literal
