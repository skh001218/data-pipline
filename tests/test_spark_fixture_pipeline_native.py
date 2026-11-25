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
    src = Path(__file__).resolve().parents[1] / 'src'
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
    assert_no_final_silver(root)
    assert local_lock_doubles == []
