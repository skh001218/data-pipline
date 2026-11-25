"""향후 부모가 정확히 허가할 caller 한 건. 기본 수집/실행은 Spark 기동 없이 SKIP."""
import os
from pathlib import Path
import sys

import pytest

from test_candidate_protection import local_lock_doubles

pytestmark = pytest.mark.skipif(
    os.environ.get('PARENT_S4_CONNECT_ONCE') != '1',
    reason='부모의 별도 PARENT_S4_CONNECT_ONCE=1 허가가 필요한 native 코드 준비 시험',
)


@pytest.fixture
def connect_native_spark(tmp_path, monkeypatch):
    """기존 부모 recipe의 소유 session 종료→gateway stdin EOF→30초 reap을 따른다."""
    if os.environ.get('PARENT_S4_CONNECT_ONCE') != '1':
        pytest.skip('별도 caller native 실행 허가 없음')
    # 이 아래는 이번 코드준비 단계에서 실행하지 않는다. 런타임/자원 입장은 부모 소유다.
    from pyspark import SparkContext
    from pyspark.sql import SparkSession

    scratch = Path('/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch')
    src = Path('/home/skh/.hermes/profiles/ub370-ube0c/paseo-team/dev-lead/stage4-fixture-connection-candidate/src')
    assert tmp_path.is_relative_to(scratch)
    assert os.environ.get('JAVA_HOME'), '부모가 검증한 Java 21 runtime을 전달해야 한다'
    assert SparkContext._active_spark_context is None and SparkContext._gateway is None
    # 드라이버의 pytest helper는 executor PYTHONPATH에 넣지 않는다.
    monkeypatch.setenv('PYTHONPATH', str(src))
    monkeypatch.setenv('PYSPARK_PYTHON', sys.executable)
    monkeypatch.setenv('PYSPARK_DRIVER_PYTHON', sys.executable)
    monkeypatch.setenv('SPARK_LOCAL_IP', '127.0.0.1')
    monkeypatch.setenv('SPARK_LOCAL_DIRS', str(tmp_path / 'spark-local'))
    monkeypatch.setenv('JAVA_TOOL_OPTIONS', '-Djava.io.tmpdir=' + str(tmp_path))
    session = None
    try:
        session = (
            SparkSession.builder.master('local[1]')
            .appName('s4-connect-owned-fixture')
            .config('spark.ui.enabled', 'false')
            .config('spark.driver.host', '127.0.0.1')
            .config('spark.driver.bindAddress', '127.0.0.1')
            .config('spark.sql.session.timeZone', 'UTC')
            .config('spark.sql.shuffle.partitions', '2')
            .config('spark.driver.memory', '512m')
            .config('spark.sql.warehouse.dir', str(tmp_path / 'warehouse'))
            .config('spark.executorEnv.PYTHONPATH', str(src))
            .getOrCreate()
        )
        assert session.version == '4.3.0'
        assert session.sparkContext._jvm.java.lang.System.getProperty('java.version').startswith('21.')
        yield session
    finally:
        try:
            if session is not None:
                session.stop()
        finally:
            gateway = SparkContext._gateway
            if gateway is not None and getattr(gateway, 'proc', None) is not None:
                process = gateway.proc
                if process.stdin is not None and not process.stdin.closed:
                    process.stdin.close()
                # 제한시간 초과는 그대로 실패 보고한다. 자동 재시도/kill/삭제는 하지 않는다.
                assert process.wait(timeout=30) == 0


def assert_candidate_tables(actual, expected):
    """전체 Arrow schema와 모든 열 값·동일 행 출현 횟수를 기존 비교기로 대조한다."""
    from test_spark_silver_pipeline import multiset

    assert actual.schema.equals(expected.schema, check_metadata=True), '후보 전체 schema 불일치'
    assert multiset(actual) == multiset(expected), '후보 전체 열 값 또는 multiplicity 불일치'


def test_native_single_fixture_public_default_pipeline(connect_native_spark, tmp_path, local_lock_doubles):
    """실 Spark 기본 엔진/공개 reader, 실제 Arrow/lake와 PG 잠금 경계 double 한 건."""
    import pyarrow.parquet as pq
    from ingest.spark_fixture_pipeline import prepare_spark_fixture_pipeline
    from test_spark_fixture_pipeline import fixture_arguments, assert_no_final_silver

    root = tmp_path / 'native-owned-fixture'
    args = fixture_arguments(root)
    # PG 연결은 기존 local_lock_doubles만 대체한다. Spark 엔진과 reader는 패치하지 않는다.
    report = prepare_spark_fixture_pipeline(connect_native_spark, **args)
    assert report['fixture_only'] is True and report['native_execution'] is False
    assert report['split_gate'].source_records == 5
    candidate = report['silver_candidate']
    assert candidate['quality_counts']['input_count'] == 3
    assert candidate['quality_counts']['silver_count'] == 2
    assert candidate['quality_counts']['quarantine_count'] == 1
    assert {name: pq.ParquetFile(path).metadata.num_rows
            for name, path in candidate['paths'].items()} == {
                'silver_events': 2, 'quarantine_silver': 1,
            }
    # 공개 bronze reader의 pin 검증을 재사용해 Python oracle 입력을 독립적으로 읽는다.
    from ingest.silver import read_bronze_day, prepare_silver_rows, write_silver_candidates
    from lake_io import DatasetPolicy, LocalBackend

    backend = LocalBackend(root, policy=DatasetPolicy('real'))
    bronze = read_bronze_day(
        backend, reader_id='fixture-oracle-reader',
        source_file_id=report['source_file_id'], expected_run_id=args['raw_run_id'],
        day=args['day'],
    )
    assert bronze.input_count == args['expected_day_input_count']
    # 정제 해석은 기존 Python 구현만 사용하며 native 결과를 oracle 입력으로 쓰지 않는다.
    oracle_root = tmp_path / 'python-oracle'
    oracle_root.mkdir(mode=0o700, exist_ok=False)
    oracle_backend = LocalBackend(oracle_root, policy=DatasetPolicy('real'))
    expected = write_silver_candidates(
        oracle_backend, run_id='oracle', day=args['day'],
        result=prepare_silver_rows(
            bronze.rows, day=args['day'], allowed_event_types=args['allowed_event_types'],
        ),
    )
    assert report['paths'] == candidate['paths']
    assert set(candidate['paths']) == set(expected) == {'silver_events', 'quarantine_silver'}
    for dataset, path in candidate['paths'].items():
        assert Path(path).resolve(strict=True).is_relative_to(root.resolve(strict=True))
        # 공개 Parquet reader로 후보 전체를 읽고 원래 순서의 전체 schema도 검증한다.
        with pq.ParquetFile(path) as actual, pq.ParquetFile(expected[dataset]) as reference:
            assert_candidate_tables(actual.read(), reference.read())
    assert report['output_budget']['output_bytes'] <= args['max_output_bytes']
    assert_no_final_silver(root)
    assert local_lock_doubles == []
