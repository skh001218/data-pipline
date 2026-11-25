"""S4-CONNECT-B: 실제 저장 경로와 외부 Spark/PG doubles의 합성 연결 시험."""
import gzip
import hashlib
import importlib
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from test_candidate_protection import local_lock_doubles
from test_spark_csv_split import Spark, normal, stream
from test_spark_silver_pipeline import Expr, Frame, multiset
from ingest.records import iter_csv_records
from ingest.silver import _ORIGINAL_FIELDS, prepare_silver_rows, write_silver_candidates
from ingest.spark_silver import SparkSilverResult
from lake_io import DatasetPolicy, LocalBackend, ManifestError

SCRATCH = Path('/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch')
DAY = date(2020, 1, 1)


def test_fixture_connection_entrypoint_exists():
    module = importlib.import_module('ingest.spark_fixture_pipeline')
    assert callable(module.prepare_spark_fixture_pipeline)


def fixture_arguments(root):
    """논리 개행을 포함한 작은 합성 CSV만 쓰고 모든 보호 예산을 명시한다."""
    first = normal()
    first[-1] = 'session'
    second = list(first)
    second[2] = '0008'
    rejected = list(first)
    rejected[1] = 'purchase'
    other_day = list(first)
    other_day[0] = '2020-01-02 00:00:00 UTC'
    raw = stream([first, second, rejected, other_day, ['bad']]).getvalue()
    return dict(
        fixture_root=root, gzip_bytes=gzip.compress(raw, mtime=0),
        expected_month='2020-01', day=DAY, expected_input_count=5,
        expected_day_input_count=3, batch_size=1, raw_run_id='fixture-raw',
        silver_run_id='fixture-silver', reader_id='fixture-reader',
        conninfo='synthetic-unused', max_uncompressed_bytes=10000,
        max_output_bytes=100000, min_free_bytes=0,
        gate_memory_limit_bytes=32 * 1024 * 1024,
        gate_spill_dir_name='fixture-gate', gate_max_spill_bytes=0,
        allowed_event_types={'view'},
    )


def patch_public(monkeypatch, caller, module, name, replacement):
    """직접 import와 지연 import 모두에서 같은 공개 API 관찰자를 적용한다."""
    original = getattr(module, name)
    for alias, value in list(vars(caller).items()):
        if value is original:
            monkeypatch.setattr(caller, alias, replacement)
    monkeypatch.setattr(module, name, replacement)
    return original


def assert_no_final_silver(root):
    """후보 파일 보존과 별개로 최종 silver 활성화는 항상 없어야 한다."""
    backend = LocalBackend(root, policy=DatasetPolicy('real'))
    for dataset in ('silver_events', 'quarantine_silver'):
        assert backend.list_versions(dataset, f'event_date={DAY}') == []


@pytest.fixture
def connection(tmp_path, monkeypatch, local_lock_doubles):
    import ingest.spark_silver as engine
    from pyspark.sql import functions as F

    caller = importlib.import_module('ingest.spark_fixture_pipeline')
    assert tmp_path.is_relative_to(SCRATCH), '시험 --basetemp는 승인 scratch 아래여야 한다'
    root = tmp_path / 'fresh-fixture'
    args = fixture_arguments(root)
    spark = Spark()
    state = SimpleNamespace(classified=0, rows=[], accepted=None, rejected=None)
    backend = LocalBackend(root, policy=DatasetPolicy('real'))

    def pinned():
        pins = backend.data / '_manifests' / '_readers' / args['reader_id']
        return any(p.is_file() for p in pins.rglob('*'))

    for name in ('count', 'max', 'col', 'lit'):
        monkeypatch.setattr(F, name, lambda *unused: Expr())

    def read(injected, paths):
        assert injected is spark and pinned()
        # 실제 Spark reader가 누락된 물리 data_origin을 real로 보정하는 경계다.
        state.rows = [dict(row, data_origin=row.get('data_origin', 'real'))
                      for path in paths for row in pq.ParquetFile(path).read().to_pylist()]
        class Input:
            def agg(self, *unused): return self
            def first(self):
                class Stats(dict):
                    input_count = len(state.rows)
                return Stats(source_file_id=0, event_date=0, data_origin=0)
        return Input()

    def classify(frame, **kwargs):
        assert pinned()
        assert kwargs == dict(mode='real', day=DAY, allowed_event_types={'view'})
        state.classified += 1
        result = prepare_silver_rows(state.rows, day=DAY, allowed_event_types={'view'})
        state.accepted = Frame(result.silver_rows, pinned)
        state.rejected = Frame(result.quarantine_rows, pinned)
        missing = {name: sum(row.get(name) is None or not str(row[name]).strip()
                             for row in state.rows) for name in _ORIGINAL_FIELDS}
        return SparkSilverResult(
            state.accepted, state.rejected, result.input_count,
            result.silver_count, result.quarantine_count, result.retransmission_count,
            dict(result.quarantine_reason_counts), missing,
        )

    monkeypatch.setattr(engine, '_read_bronze_files', read)
    monkeypatch.setattr(engine, 'prepare_spark_silver', classify)

    def invoke(**changes):
        return caller.prepare_spark_fixture_pipeline(spark, **(args | changes))

    return SimpleNamespace(**locals())


def test_small_fixture_real_storage_gate_publish_and_reader(connection):
    c = connection
    report = c.invoke()
    assert report['fixture_only'] is True
    assert report['native_execution'] is False
    assert report['source_file_id'] == hashlib.sha256(c.args['gzip_bytes']).hexdigest()
    assert report['split_gate'].source_records == 5
    assert report['split_gate'].bronze_rows == 4
    assert report['split_gate'].quarantine_rows == 1
    assert report['bronze_run'].run.run_id == c.args['raw_run_id']
    candidate = report['silver_candidate']
    assert candidate['quality_counts']['input_count'] == 3
    assert candidate['quality_counts']['silver_count'] == 2
    assert candidate['quality_counts']['quarantine_count'] == 1
    # CSV 논리 레코드 ID를 기존 parser와 직접 대조한다.
    import io
    logical = list(iter_csv_records(io.BytesIO(gzip.decompress(c.args['gzip_bytes'])), report['source_file_id']))
    expected_ids = [(r.source_record_no, r.source_event_id) for r in logical[:3]]
    assert [(r['source_record_no'], r['source_event_id']) for r in c.state.rows] == expected_ids
    oracle = LocalBackend(c.tmp_path / 'oracle', policy=DatasetPolicy('real'))
    expected = write_silver_candidates(
        oracle, run_id='oracle', day=DAY,
        result=prepare_silver_rows(c.state.rows, day=DAY, allowed_event_types={'view'}),
    )
    for dataset, path in candidate['paths'].items():
        with pq.ParquetFile(path) as actual, pq.ParquetFile(expected[dataset]) as reference:
            assert multiset(actual.read()) == multiset(reference.read())
    assert c.state.classified == 1
    assert (c.state.accepted.calls, c.state.rejected.calls) == (2, 2)
    assert not c.pinned()
    assert_no_final_silver(c.root)


def test_late_crc_blocks_gate_bronze_activation_and_silver(connection, monkeypatch):
    c = connection
    import ingest.split_gate as gate
    def forbidden(*args, **kwargs): pytest.fail('CRC 실패 뒤 gate 실행')
    patch_public(monkeypatch, c.caller, gate, 'validate_split_staging', forbidden)
    # 무압축 멤버의 뒤쪽 트레일러를 망가뜨려 첫 배치 저장 뒤 CRC 실패를 만든다.
    import csv
    import io
    rows = list(csv.reader(io.StringIO(gzip.decompress(c.args['gzip_bytes']).decode(), newline='')))[1:]
    rows[1][5] = 'x' * 70000
    damaged = bytearray(gzip.compress(stream(rows).getvalue(), compresslevel=0, mtime=0))
    damaged[-8] ^= 1
    with pytest.raises(ValueError, match='invalid gzip member'):
        c.invoke(gzip_bytes=bytes(damaged), max_uncompressed_bytes=100000, max_output_bytes=1000000)
    assert c.spark.sizes and list(c.backend.data.rglob('*.parquet'))
    assert c.state.classified == 0
    assert not (c.backend.data / '_manifests').exists()
    assert_no_final_silver(c.root)


def test_actual_gate_rejects_corrupt_staging_before_activation(connection, monkeypatch):
    c = connection
    import ingest.split_gate as gate
    original = gate.validate_split_staging
    visited = []
    def corrupt_then_validate(backend, *args, **kwargs):
        visited.append(True)
        path = next((backend.data / '_staging').rglob('*.parquet'))
        # 정상 raw writer 이후 파일을 훼손하여 기존 gate 자체의 거부를 관찰한다.
        path.write_bytes(b'fixture-invalid-parquet')
        return original(backend, *args, **kwargs)
    patch_public(monkeypatch, c.caller, gate, 'validate_split_staging', corrupt_then_validate)
    with pytest.raises((ValueError, OSError, pa.ArrowInvalid, ManifestError)):
        c.invoke()
    assert visited and c.state.classified == 0
    assert not (c.backend.data / '_manifests').exists()
    assert list(c.backend.data.rglob('*.parquet'))
    assert_no_final_silver(c.root)


def test_candidate_writer_failure_preserves_diagnostics_and_releases_pin(connection, monkeypatch):
    c = connection
    import ingest.spark_silver as engine
    original = engine.prepare_spark_silver
    def fail_on_second_action(*args, **kwargs):
        result = original(*args, **kwargs)
        c.state.accepted.fail_on = (2, 1)
        return result
    monkeypatch.setattr(engine, 'prepare_spark_silver', fail_on_second_action)
    with pytest.raises(RuntimeError, match='중간 스트리밍 장애'):
        c.invoke()
    partial = c.backend.data / '_staging' / c.args['silver_run_id']
    files = list(partial.rglob('*.parquet'))
    assert files
    assert pq.ParquetFile(files[0]).metadata.num_rows == 1
    assert c.state.classified == 1 and not c.pinned()
    assert_no_final_silver(c.root)


@pytest.mark.parametrize('kind', ['empty', 'existing', 'symlink', 'alias'])
def test_existing_or_alias_root_is_rejected_without_changes(connection, kind):
    c = connection
    c.root.mkdir()
    sentinel = c.root / 'keep'
    if kind == 'existing': sentinel.write_bytes(b'unchanged')
    root = c.root
    if kind == 'symlink':
        root = c.tmp_path / 'link'
        root.symlink_to(c.root, target_is_directory=True)
    if kind == 'alias': root = str(c.root) + '/../fresh-fixture'
    before = {str(p.relative_to(c.root)): p.read_bytes() for p in c.root.rglob('*') if p.is_file()}
    with pytest.raises((ValueError, FileExistsError, OSError)):
        c.invoke(fixture_root=root)
    assert before == {str(p.relative_to(c.root)): p.read_bytes() for p in c.root.rglob('*') if p.is_file()}
    assert c.spark.sizes == [] and c.state.classified == 0


@pytest.mark.parametrize('stage', ['raw', 'combined'])
def test_total_budget_blocks_success_preserves_partial_and_never_publishes_silver(connection, monkeypatch, stage):
    c = connection
    if stage == 'combined':
        import ingest.spark_silver_pipeline as pipeline
        from lake_io.run_budget import measure_run_outputs
        from lake_io.staging_stats import measure_run_staging
        original = pipeline.prepare_spark_silver_candidates
        def add_diagnostic(backend, *args, **kwargs):
            result = original(backend, *args, **kwargs)
            raw = measure_run_outputs(backend, c.args['raw_run_id'],
                                      expected_partitions=(), spill_paths=()).output_bytes
            silver = measure_run_staging(backend, c.args['silver_run_id']).output_bytes
            limit = c.args['max_output_bytes']
            # raw는 이미 versions에 있다. 각 run 단독은 한도 안이고 합계만 넘게 한다.
            assert list(backend.data.glob('*/*/v=fixture-raw'))
            assert 0 < raw < limit and 0 < silver < limit
            filler = limit - silver - raw // 2
            assert filler > 0
            diagnostic = backend.data / '_staging' / c.args['silver_run_id'] / 'diagnostic'
            diagnostic.write_bytes(b'x' * filler)
            assert silver + filler < limit < raw + silver + filler
            return result
        patch_public(monkeypatch, c.caller, pipeline, 'prepare_spark_silver_candidates', add_diagnostic)
    with pytest.raises((ValueError, OSError, RuntimeError)):
        c.invoke(**({'max_output_bytes': 1} if stage == 'raw' else {}))
    assert_no_final_silver(c.root)
    assert not c.pinned()
    if stage == 'raw':
        assert c.state.classified == 0
        assert not (c.backend.data / '_manifests').exists()
    else:
        assert c.state.classified == 1
        assert list((c.backend.data / '_staging' / c.args['silver_run_id']).rglob('*'))


def test_publication_diagnostics_never_attach_raw_exception(connection, monkeypatch):
    import lake_io
    original = lake_io.publish_bronze_run
    marker = 'SYNTHETIC_PRIVATE_DIAGNOSTIC_MARKER'
    def diagnosed(*args, **kwargs):
        result = original(*args, **kwargs)
        return SimpleNamespace(run=result.run, diagnostics=[RuntimeError(marker)])
    patch_public(monkeypatch, connection.caller, lake_io, 'publish_bronze_run', diagnosed)
    with pytest.raises(RuntimeError) as error:
        connection.invoke()
    assert marker not in str(error.value)
    assert marker not in repr(getattr(error.value, '__notes__', []))
    assert connection.state.classified == 0
