"""S4-RAW-B: 합성 CSV와 실제 Arrow, Spark 외부 경계 doubles만 사용한다."""
import csv
import importlib
import io
from collections import Counter
from pathlib import Path
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest

import pyarrow as pa

from ingest.bronze_output import _ORIGINAL_FIELDS, _SCHEMAS, write_bronze_staging
from ingest.records import iter_csv_records
from lake_io import DatasetPolicy, LocalBackend

SOURCE = 'a' * 64
RUN = 'raw-candidate'


class RDD:
    def __init__(self, rows): self.rows = rows
    def map(self, fn): return RDD([fn(row) for row in self.rows])
    def filter(self, fn): return RDD([row for row in self.rows if fn(row)])


class Spark:
    """기동 없이 DataFrame→RDD 변환·분할과 typed DataFrame 경계를 실행한다."""
    def __init__(self, fail_at=None, corrupt=False):
        self.sizes, self.fail_at, self.corrupt = [], fail_at, corrupt
        self.destinations = []

    def createDataFrame(self, rows, schema):
        rows = rows.rows if isinstance(rows, RDD) else rows
        self.sizes.append(len(rows))
        if len(self.sizes) == self.fail_at:
            raise RuntimeError('synthetic Spark failure')
        values = [dict(row) for row in rows]
        if self.corrupt and 'event_time' in schema.names and values:
            values[-1]['brand'] = 'fault_test'
        objects = [SimpleNamespace(asDict=lambda recursive=False, row=row: dict(row)) for row in values]
        def mode(value):
            assert value == 'errorifexists'
            def parquet(destination):
                path = Path(destination)
                path.mkdir(exist_ok=False)
                self.destinations.append(path)
                arrow_schema = next(s for s in _SCHEMAS.values() if s.names == schema.names)
                # 최종 writer의 오류 주입과 분리한 native Spark 쓰기 경계 double.
                with pq.ParquetWriter(path / 'part-00000.parquet', arrow_schema) as writer:
                    writer.write_table(pa.Table.from_pylist(values, schema=arrow_schema))
            return SimpleNamespace(parquet=parquet)
        return SimpleNamespace(rdd=RDD(objects), write=SimpleNamespace(mode=mode))


def stream(rows):
    text = io.StringIO(newline='')
    writer = csv.writer(text)
    writer.writerow(_ORIGINAL_FIELDS)
    writer.writerows(rows)
    return io.BytesIO(text.getvalue().encode())


def normal(day='01'):
    return [f'2020-01-{day} 00:00:00 UTC', 'view', '0007', '', '', '한글\r\n"상표"', '01.20', '01', '']


def prepare(backend, rows, *, spark=None, count=None, **kwargs):
    module = importlib.import_module('ingest.spark_csv_split')
    limits = {'max_output_bytes': 10**7, 'min_free_bytes': 0}
    limits.update(kwargs)
    return module.prepare_spark_csv_split_candidates(
        backend, spark or Spark(), stream(rows), run_id=RUN, source_file_id=SOURCE,
        expected_month='2020-01', expected_input_count=len(rows) if count is None else count,
        batch_size=2, **limits,
    )


def output(backend):
    # 합성 시험 저장소만 읽으며 전체 열과 중복도를 비교한다.
    return Counter((str(p.parent.relative_to(backend.data / '_staging' / RUN)), repr(row))
                   for dataset in _SCHEMAS
                   for p in (backend.data / '_staging' / RUN / dataset).rglob('*.parquet')
                   for row in pq.ParquetFile(p).read().to_pylist())


def test_spark_split_matches_python_all_columns_and_gate(tmp_path):
    from ingest.split_gate import validate_split_staging
    backend = LocalBackend(tmp_path / 'spark', policy=DatasetPolicy('real'))
    reference = LocalBackend(tmp_path / 'python', policy=DatasetPolicy('real'))
    rows = [normal(), normal('02'), normal(), ['bad'], ['', *normal()[1:]], ['bad-time', *normal()[1:]]]
    engine = Spark()
    result = prepare(backend, rows, spark=engine)
    canonical = iter_csv_records(stream(rows), SOURCE)
    expected = write_bronze_staging(reference, RUN, SOURCE, canonical, batch_rows=2,
                                    max_output_bytes=10**7, min_free_bytes=0)
    assert output(backend) == output(reference)
    assert result['stats'] == expected
    assert max(engine.sizes) <= 2 and len(engine.sizes) > 3
    assert len(engine.destinations) == len(engine.sizes) - 3
    run_root = backend.data / '_staging' / RUN
    assert len({p.parent for p in engine.destinations}) == 1
    assert all(p.parent.parent == run_root and p.parent.name.startswith('spark-csv-transfer-')
               and p.stat().st_dev == run_root.stat().st_dev for p in engine.destinations)
    assert all(pq.ParquetFile(p / 'part-00000.parquet').metadata.num_rows <= 2
               for p in engine.destinations)
    gate = validate_split_staging(backend, **result['split_gate_args'],
                                 memory_limit_bytes=32*1024*1024,
                                 spill_dir_name='check', max_spill_bytes=0)
    assert gate.source_records == len(rows)
    assert not (backend.data / '_manifests').exists()


@pytest.mark.parametrize('kind', ['month', 'count', 'spark', 'corrupt', 'csv'])
def test_late_failure_preserves_partial_and_active(tmp_path, kind):
    backend = LocalBackend(tmp_path / 'lake', policy=DatasetPolicy('real'))
    active = backend.data / '_manifests' / 'sentinel.json'
    active.parent.mkdir(parents=True)
    active.write_bytes(b'active unchanged')
    rows = [normal(), normal(), normal('02')]
    if kind == 'month': rows[-1][0] = '2020-02-01 00:00:00 UTC'
    engine = Spark(fail_at=3 if kind == 'spark' else None)
    if kind == 'corrupt':
        # 첫 배치는 정상, 두 번째 배치에서 모든 열 비교가 혼입을 거부해야 한다.
        original = engine.createDataFrame
        def create(*args, **kwargs):
            engine.corrupt = len(engine.sizes) >= 2
            return original(*args, **kwargs)
        engine.createDataFrame = create
    with pytest.raises((ValueError, RuntimeError, UnicodeDecodeError)):
        if kind == 'csv':
            module = importlib.import_module('ingest.spark_csv_split')
            raw = stream(rows).getvalue() + b'\xff'
            module.prepare_spark_csv_split_candidates(
                backend, engine, io.BytesIO(raw), run_id=RUN, source_file_id=SOURCE,
                expected_month='2020-01', expected_input_count=3, batch_size=2,
                max_output_bytes=10**7, min_free_bytes=0)
        else:
            prepare(backend, rows, spark=engine, count=4 if kind == 'count' else None)
    assert active.read_bytes() == b'active unchanged'
    if kind != 'csv': assert list(backend.data.rglob('*.parquet'))


@pytest.mark.parametrize('kind', ['file', 'symlink', 'policy'])
def test_preflight_rejects_before_consuming(tmp_path, kind):
    backend = LocalBackend(tmp_path / 'lake', policy=DatasetPolicy('real'))
    if kind == 'policy': backend = LocalBackend(tmp_path / 'fault', policy=DatasetPolicy('fault_test', batch_id='b'*64))
    else:
        directory = backend.staging_dir('bronze_real', 'event_date=2020-01-31', RUN)
        path = directory / 'part-000000.parquet'
        if kind == 'file': path.write_bytes(b'keep')
        else: path.symlink_to(tmp_path / 'missing')
    class Unread(io.BytesIO):
        def readinto(self, *args): pytest.fail('preflight 전에 입력 소비')
    module = importlib.import_module('ingest.spark_csv_split')
    with pytest.raises((ValueError, OSError)):
        module.prepare_spark_csv_split_candidates(
            backend, Spark(), Unread(), run_id=RUN, source_file_id=SOURCE,
            expected_month='2020-01', expected_input_count=1, batch_size=2,
            max_output_bytes=10**7, min_free_bytes=0)


def test_quarantine_only_does_not_establish_month(tmp_path):
    backend = LocalBackend(tmp_path / 'lake', policy=DatasetPolicy('real'))
    with pytest.raises(ValueError, match='bronze 날짜'):
        prepare(backend, [['bad']])


def test_partial_parquet_write_is_preserved_and_stream_stays_owned(tmp_path, monkeypatch):
    backend = LocalBackend(tmp_path / 'lake', policy=DatasetPolicy('real'))
    module = importlib.import_module('ingest.spark_csv_split')
    original = pq.write_table
    calls = 0
    def write(table, target):
        nonlocal calls
        calls += 1
        if calls == 2:
            target.write(b'partial diagnostic')
            raise OSError('synthetic disk failure')
        return original(table, target)
    monkeypatch.setattr(pq, 'write_table', write)
    raw = stream([normal(), normal('02')])
    with pytest.raises(OSError, match='disk failure'):
        module.prepare_spark_csv_split_candidates(
            backend, Spark(), raw, run_id=RUN, source_file_id=SOURCE,
            expected_month='2020-01', expected_input_count=2, batch_size=2,
            max_output_bytes=10**7, min_free_bytes=0)
    assert not raw.closed
    files = list(backend.data.rglob('*.parquet'))
    final_files = [p for p in files if p.parent.parent.name in _SCHEMAS]
    assert len(final_files) == 2
    assert len(files) == 4
    assert any(p.read_bytes() == b'partial diagnostic' for p in final_files)
    assert not (backend.data / '_manifests').exists()


def test_streaming_decoder_failure_after_written_batch(tmp_path):
    backend = LocalBackend(tmp_path / 'lake', policy=DatasetPolicy('real'))
    module = importlib.import_module('ingest.spark_csv_split')
    first = stream([normal(), normal()]).getvalue()
    class Chunks(io.RawIOBase):
        def __init__(self): self.chunks = iter([first, b'\xff', b''])
        def readable(self): return True
        def readinto(self, target):
            data = next(self.chunks, b'')
            target[:len(data)] = data
            return len(data)
    raw = Chunks()
    with pytest.raises(UnicodeDecodeError):
        module.prepare_spark_csv_split_candidates(
            backend, Spark(), raw, run_id=RUN, source_file_id=SOURCE,
            expected_month='2020-01', expected_input_count=3, batch_size=2,
            max_output_bytes=10**7, min_free_bytes=0)
    assert len(list(backend.data.rglob('*.parquet'))) == 2
    assert len(list((backend.data / '_staging' / RUN / 'bronze_real').rglob('*.parquet'))) == 1
    assert not raw.closed


@pytest.mark.parametrize(('name', 'value'), [
    ('max_output_bytes', 0), ('max_output_bytes', True),
    ('min_free_bytes', -1), ('min_free_bytes', False),
])
def test_budget_invalid_before_input(tmp_path, name, value):
    backend = LocalBackend(tmp_path / 'lake', policy=DatasetPolicy('real'))
    class Unread(io.BytesIO):
        def readinto(self, target): pytest.fail('잘못된 예산으로 입력 소비')
    module = importlib.import_module('ingest.spark_csv_split')
    limits = {'max_output_bytes': 10**7, 'min_free_bytes': 0, name: value}
    with pytest.raises(ValueError, match=name):
        module.prepare_spark_csv_split_candidates(
            backend, Spark(), Unread(), run_id=RUN, source_file_id=SOURCE,
            expected_month='2020-01', expected_input_count=1, batch_size=2, **limits)
    assert not backend.data.exists()


@pytest.mark.parametrize('kind', ['output', 'free'])
def test_budget_initial_limit_before_input(tmp_path, monkeypatch, kind):
    from lake_io import staging_stats
    backend = LocalBackend(tmp_path / 'lake', policy=DatasetPolicy('real'))
    intermediate = backend.data / '_staging' / RUN / 'intermediate'
    intermediate.mkdir(parents=True)
    existing = intermediate / 'keep'
    existing.write_bytes(b'123')
    monkeypatch.setattr(staging_stats.shutil, 'disk_usage', lambda _: SimpleNamespace(free=10))
    class Unread(io.BytesIO):
        def readinto(self, target): pytest.fail('초기 한도 초과로 입력 소비')
    module = importlib.import_module('ingest.spark_csv_split')
    with pytest.raises(ValueError, match='출력량' if kind == 'output' else '가용 디스크'):
        module.prepare_spark_csv_split_candidates(
            backend, Spark(), Unread(), run_id=RUN, source_file_id=SOURCE,
            expected_month='2020-01', expected_input_count=1, batch_size=2,
            max_output_bytes=2 if kind == 'output' else 10**7,
            min_free_bytes=11 if kind == 'free' else 0)
    assert existing.read_bytes() == b'123'
    assert not list(backend.data.rglob('*.parquet'))


def test_budget_rechecked_before_file_open(tmp_path, monkeypatch):
    from lake_io import staging_stats
    backend = LocalBackend(tmp_path / 'lake', policy=DatasetPolicy('real'))
    engine = Spark()
    monkeypatch.setattr(staging_stats.shutil, 'disk_usage',
                        lambda _: SimpleNamespace(free=2 if engine.sizes else 10))
    with pytest.raises(ValueError, match='가용 디스크'):
        prepare(backend, [normal()], spark=engine, min_free_bytes=3)
    assert not list(backend.data.rglob('*.parquet'))


@pytest.mark.parametrize('kind', ['output', 'free'])
def test_budget_post_write_stops_next_file_preserves_active(tmp_path, monkeypatch, kind):
    from lake_io import staging_stats
    backend = LocalBackend(tmp_path / 'lake', policy=DatasetPolicy('real'))
    active = backend.data / '_manifests' / 'sentinel.json'
    active.parent.mkdir(parents=True)
    active.write_bytes(b'active unchanged')
    monkeypatch.setattr(staging_stats.shutil, 'disk_usage', lambda _: SimpleNamespace(
        free=2 if list(backend.data.rglob('*.parquet')) else 10))
    with pytest.raises(ValueError, match='출력량' if kind == 'output' else '가용 디스크'):
        prepare(backend, [normal(), normal('02'), normal('03')],
                max_output_bytes=1 if kind == 'output' else 10**7,
                min_free_bytes=3 if kind == 'free' else 0)
    files = list(backend.data.rglob('*.parquet'))
    assert len(files) == 1
    assert pq.ParquetFile(files[0]).metadata.num_rows == 1
    assert active.read_bytes() == b'active unchanged'


def test_budget_final_measure_includes_late_run_output(tmp_path, monkeypatch):
    from ingest import records
    backend = LocalBackend(tmp_path / 'lake', policy=DatasetPolicy('real'))
    original = records.iter_csv_records
    late = backend.data / '_staging' / RUN / 'intermediate' / 'late'
    def ending(stream, source_file_id):
        # EOF에 추가된 같은 run의 파일도 최종 측정에 포함해야 한다.
        yield from original(stream, source_file_id)
        late.parent.mkdir(parents=True)
        late.write_bytes(b'x' * 100_001)
    monkeypatch.setattr(records, 'iter_csv_records', ending)
    with pytest.raises(ValueError, match='출력량'):
        # 배치를 정확히 채워 첫 쓰기 이후 다음 순회에서 EOF를 확인한다.
        prepare(backend, [normal(), normal()], max_output_bytes=100_000)
    assert late.stat().st_size == 100_001
    assert len(list(backend.data.rglob('*.parquet'))) == 2
    assert len(list((backend.data / '_staging' / RUN / 'bronze_real').rglob('*.parquet'))) == 1
    assert not (backend.data / '_manifests').exists()
