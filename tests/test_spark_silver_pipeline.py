"""실 Arrow·저장소와 합성 Spark 경계로 필수 staging 연결을 검증한다."""
import importlib
from collections import Counter
from datetime import UTC, date, datetime
from decimal import Decimal
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import types as T

from test_candidate_protection import local_lock_doubles
from test_stage2_silver import DAY, SOURCE, bronze_row
from ingest.silver import _ORIGINAL_FIELDS, prepare_silver_rows, write_silver_candidates
from ingest.spark_silver import SparkSilverResult
from lake_io import (BronzeChecks, DatasetPolicy, LocalBackend, PartitionLock,
                     publish_bronze_run, ManifestError)


def test_required_entrypoint():
    m = importlib.import_module('ingest.spark_silver_pipeline')
    assert callable(m.prepare_spark_silver_candidates)


class Frame:
    """JVM 결과 수집 대신 실제 임시 Parquet를 쓰는 Spark writer 경계다."""
    def __init__(self, rows, pinned, *, price_type=None, fail_on=None):
        self.rows, self.pinned = rows, pinned
        self.calls, self.fail_on = 0, fail_on
        self.schema = T.StructType([T.StructField('price', price_type or T.DecimalType(3, 1))])
        self.written_path = None

    @property
    def write(self): return self

    def mode(self, mode):
        assert mode == 'errorifexists'
        return self

    def parquet(self, target):
        assert self.pinned()
        from pathlib import Path
        folder = Path(target)
        folder.mkdir(exist_ok=False)
        self.written_path = folder / 'part-00000.parquet'
        # 실제 Spark DateType처럼 저장하고 이후 기존 날짜 혼입 검증을 통과시킨다.
        values = [dict(row, event_date=(date.fromisoformat(row['event_date'])
                  if isinstance(row.get('event_date'), str) else row.get('event_date')))
                  for row in self.rows]
        pq.write_table(pa.Table.from_pylist(values, schema=self.parquet_schema), self.written_path)

    def toLocalIterator(self, *args, **kwargs):
        pytest.fail('JVM task-result 행 수집 금지')

    def collect(self):
        pytest.fail('전체 collect 금지')

    def toPandas(self):
        pytest.fail('Pandas 변환 금지')


class Expr:
    """공개 reader의 Spark 집계 표현식 경계만 대체한다."""
    def alias(self, *args): return self
    def eqNullSafe(self, *args): return self
    def cast(self, *args): return self
    def __invert__(self): return self


@pytest.fixture
def case(tmp_path, monkeypatch, local_lock_doubles, request):
    import ingest.spark_silver as engine
    from pyspark.sql import functions as F
    from ingest.spark_silver_pipeline import prepare_spark_silver_candidates

    backend = LocalBackend(tmp_path / 'synthetic', policy=DatasetPolicy('real'))
    scratch = tmp_path / 'spark-scratch'
    scratch.mkdir()
    monkeypatch.setenv('TMPDIR', str(scratch))
    rows = [bronze_row(), bronze_row(2), bronze_row(3, price=''),
            bronze_row(4, event_type='purchase'), bronze_row()]
    empty = getattr(request, 'param', None)
    if empty == 'silver':
        rows = [bronze_row(4, event_type='purchase')]
    elif empty == 'quarantine':
        rows = [bronze_row(1)]
    partition = f'event_date={DAY}'
    stage = backend.staging_dir('bronze_real', partition, 'input') / 'part.parquet'
    pq.write_table(pa.Table.from_pylist(rows, schema=pa.Table.from_pylist([bronze_row()]).schema), stage)
    published = publish_bronze_run(
        backend, 'input', SOURCE, conninfo='synthetic-unused',
        outputs={('bronze_real', partition): len(rows)},
        checks=BronzeChecks(len(rows), True, True, True, True),
        max_output_bytes=1000000, min_free_bytes=0,
    )
    assert published.run.run_id == 'input'
    # 실제 LocalBackend 게시본을 먼저 만들고, 이후 함수 호출 전후 바이트를 대조한다.
    old = write_silver_candidates(
        backend, run_id='old', day=DAY,
        result=prepare_silver_rows(rows, day=DAY, allowed_event_types={'view'}),
    )
    for dataset in old:
        with PartitionLock.connect('synthetic-unused', dataset, partition) as lock:
            backend.publish(dataset, partition, 'old', lock=lock)
    before = {p: p.read_bytes() for p in backend.data.rglob('*') if p.is_file()}
    pinned = lambda: any(p.is_file() for p in (backend.data / '_manifests' / '_readers' / 'reader').rglob('*'))

    # 기대 Spark 결과는 producer 호출로 만들지 않고 각 의미 컬럼을 직접 적는다.
    silver = []
    for number, price, flags in ((1, Decimal('12.3'), ['content_duplicate_suspect']),
                                 (2, Decimal('12.3'), ['content_duplicate_suspect']),
                                 (3, None, ['price_missing'])):
        original = bronze_row(number, price='' if number == 3 else '0012.30')
        silver.append({
            **original, 'price_raw': original['price'], 'price': price,
            # 호스트 시간대 영향을 받은 naive 값도 원문 UTC로 복원해야 한다.
            'event_ts_utc': datetime(2019, 10, 1, 10, 2, 3),
            'session_key': '003|session', 'quality_flags': flags,
            'brand_normalized': ' Brand ', 'category_code_normalized': 'goods',
        })
    quarantine = [{**bronze_row(4, event_type='purchase'), 'reason_code': 'event_type_not_allowed'}]
    if empty == 'silver':
        silver = []
    elif empty == 'quarantine':
        silver, quarantine = [dict(silver[0], quality_flags=[])], []
    accepted = Frame(silver, pinned, price_type=T.DecimalType(1, 0) if empty == 'silver' else None)
    rejected = Frame(quarantine, pinned)
    result = SparkSilverResult(
        accepted, rejected, len(rows), len(silver), len(quarantine), 0 if empty else 1,
        {} if empty == 'quarantine' else {'event_type_not_allowed': 1},
        dict.fromkeys(_ORIGINAL_FIELDS, 0) | {'price': 0 if empty else 1},
    )
    from ingest.spark_silver_pipeline import _schemas
    schemas = _schemas(result)
    accepted.parquet_schema = schemas['silver_events']
    rejected.parquet_schema = schemas['quarantine_silver']
    state = SimpleNamespace(result=result, input_count=len(rows), origin=0, source=0, day=0, running=False, verified=[])
    for name in ('count', 'max', 'col', 'lit'):
        monkeypatch.setattr(F, name, lambda *args: Expr())

    class Input:
        def agg(self, *args): return self
        def first(self):
            class Stats(dict):
                @property
                def input_count(self): return state.input_count
            return Stats(source_file_id=state.source, event_date=state.day, data_origin=state.origin)

    def read(spark, paths):
        assert pinned()
        assert paths and all(p.is_file() for p in paths)
        return Input()

    def classify(dataframe, **kwargs):
        assert kwargs == {'mode': 'real', 'day': DAY, 'allowed_event_types': {'view'}}
        assert pinned()
        return state.result

    monkeypatch.setattr(engine, '_read_bronze_files', read)
    monkeypatch.setattr(engine, 'prepare_spark_silver', classify)
    # 메타데이터 최종 검증도 pin이 유지된 상태에서 수행되어야 한다.
    real_parquet = pq.ParquetFile
    def parquet(path, *args, **kwargs):
        if state.running and '_staging/new/' in str(path):
            assert pinned()
            state.verified.append(path)
        reader = real_parquet(path, *args, **kwargs)
        frame = next((f for f in (accepted, rejected) if f.written_path == path), None)
        if state.running and frame is not None:
            frame.calls += 1
            assert pinned()
            class Stream:
                # 기존 fail_on=(읽기회차, 배치번호)를 실제 Arrow 파일 읽기 경계에 유지한다.
                def __enter__(self): return self
                def __exit__(self, *exc): reader.close()
                def iter_batches(self, *a, **kw):
                    for index, batch in enumerate(reader.iter_batches(*a, **kw)):
                        if frame.fail_on == (frame.calls, index):
                            raise RuntimeError('합성 중간 스트리밍 장애')
                        yield batch
            return Stream()
        return reader
    monkeypatch.setattr(pq, 'ParquetFile', parquet)
    args = dict(run_id='new', reader_id='reader', source_file_id=SOURCE,
                expected_run_id='input', day=DAY, allowed_event_types={'view'},
                expected_input_count=len(rows), batch_size=1)
    def invoke(**changes):
        state.running = True
        try:
            return prepare_spark_silver_candidates(backend, object(), **(args | changes))
        finally:
            state.running = False
    def unchanged():
        assert all(p.read_bytes() == value for p, value in before.items())
        assert not pinned()
    return SimpleNamespace(**locals())


def multiset(table):
    """모든 컬럼과 동일 행의 출현 횟수까지 독립적으로 비교한다."""
    return Counter(tuple((k, tuple(v) if isinstance(v, list) else v)
                         for k, v in row.items()) for row in table.to_pylist())


def test_candidates_match_python_writer_all_columns_and_multiplicity(case):
    output = case.invoke()
    oracle_backend = LocalBackend(case.tmp_path / 'oracle', policy=DatasetPolicy('real'))
    expected = write_silver_candidates(
        oracle_backend, run_id='python', day=DAY,
        result=prepare_silver_rows(case.rows, day=DAY, allowed_event_types={'view'}),
    )
    for dataset, path in output['paths'].items():
        with pq.ParquetFile(path) as actual, pq.ParquetFile(expected[dataset]) as reference:
            assert actual.schema_arrow == reference.schema_arrow
            assert multiset(actual.read()) == multiset(reference.read())
    assert (case.accepted.calls, case.rejected.calls) == (2, 2)
    assert len(case.state.verified) == 2
    assert output['bronze'].run_id == 'input'
    assert output['quality_counts'] == {
        'input_count': 5, 'silver_count': 3, 'quarantine_count': 1, 'retransmission_count': 1,
        'quarantine_reason_counts': {'event_type_not_allowed': 1},
        'quality_flag_counts': {'content_duplicate_suspect': 2, 'price_missing': 1},
        'original_field_missing_counts': dict.fromkeys(_ORIGINAL_FIELDS, 0) | {'price': 1},
    }
    case.unchanged()


def test_intermediate_failure_preserves_published_and_partial_files(case):
    case.accepted.fail_on = (2, 1)
    with pytest.raises(RuntimeError, match='중간'):
        case.invoke()
    partial = case.backend.data / '_staging/new/silver_events' / f'event_date={DAY}/part-000000.parquet'
    assert partial.is_file()
    with pq.ParquetFile(partial) as parquet:
        assert parquet.metadata.num_rows == 1
    assert not (case.backend.data / '_staging/new/quarantine_silver' / f'event_date={DAY}/part-000000.parquet').exists()
    case.unchanged()


@pytest.mark.parametrize('damage', ['origin', 'source', 'date', 'count', 'run', 'expected-source',
                                    'late-origin', 'late-source', 'late-date', 'precision', 'lossy'])
def test_invalid_inputs_rejected_before_writing(case, damage):
    changes = {}
    if damage in ('origin', 'source', 'date'):
        setattr(case.state, damage if damage != 'date' else 'day', 1)
    elif damage == 'count': changes['expected_input_count'] = 6
    elif damage == 'run': changes['expected_run_id'] = 'other'
    elif damage == 'expected-source': changes['source_file_id'] = 'b' * 64
    elif damage.startswith('late-'):
        key, value = {'late-origin': ('data_origin', 'fault_test'),
                      'late-source': ('source_file_id', 'b' * 64),
                      'late-date': ('event_date', '2019-10-02')}[damage]
        case.rejected.rows[-1][key] = value
    elif damage == 'precision':
        case.accepted.schema = T.StructType([T.StructField('price', T.DecimalType(39, 1))])
    elif damage == 'lossy': case.accepted.rows[-1]['price'] = Decimal('0.123')
    with pytest.raises((ValueError, ManifestError, pa.ArrowInvalid)):
        case.invoke(**changes)
    assert not (case.backend.data / '_staging/new').exists()
    case.unchanged()


def test_existing_second_candidate_is_never_overwritten(case):
    path = case.backend.staging_dir('quarantine_silver', f'event_date={DAY}', 'new') / 'part-000000.parquet'
    path.write_bytes(b'existing-failed-candidate')
    with pytest.raises(FileExistsError): case.invoke()
    assert path.read_bytes() == b'existing-failed-candidate'
    assert not (case.backend.data / '_staging/new/silver_events' / f'event_date={DAY}/part-000000.parquet').exists()
    case.unchanged()


@pytest.mark.parametrize('case', ['silver', 'quarantine'], indirect=True)
def test_empty_outputs_keep_typed_schemas(case):
    output = case.invoke()
    dataset = 'silver_events' if case.empty == 'silver' else 'quarantine_silver'
    path = output['paths'][dataset]
    with pq.ParquetFile(path) as parquet:
            assert parquet.metadata.num_rows == 0
            assert parquet.schema_arrow.field('event_date').type == pa.date32()
            assert parquet.schema_arrow.field('price').type == (
                pa.decimal128(1, 0) if dataset == 'silver_events' else pa.string())
    case.unchanged()
