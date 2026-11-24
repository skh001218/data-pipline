"""정규화된 Spark 배치에서 실제 PG stage/commit 접점을 확인한다."""
import importlib.util

def test_stream_foreach_entrypoint_exists():
    """순수 분류·DB 함수만으로 executor/driver 접점을 구현했다고 간주하지 않는다."""
    assert importlib.util.find_spec("ingest.stream_foreach") is not None, "실제 Spark foreachBatch PG 접점 모듈이 없다"
    from ingest.stream_foreach import make_stream_foreach_batch
    assert callable(make_stream_foreach_batch)


# 기본 실행은 위 RED/구조 검사만 수행한다. 아래 SKIP은 native PASS가 아니다.
import os
from pathlib import Path
from uuid import uuid4

import pytest


_NATIVE = pytest.mark.skipif(
    os.environ.get("PARENT_S5_FOREACH_ONCE") != "1",
    reason="부모 전용 opt-in 필요: PARENT_S5_FOREACH_ONCE=1; native 미실행",
)


@pytest.fixture(scope="module")
def foreach_spark():
    """실JVM은 부모 opt-in 뒤에만 시작하며 scratch는 profile TMPDIR에 둔다."""
    if os.environ.get("PARENT_S5_FOREACH_ONCE") != "1":
        pytest.skip("부모 전용 native opt-in 필요")
    import tempfile
    from pyspark.sql import SparkSession

    profile = Path("/home/skh/.hermes/profiles/ub370-ube0c").resolve()
    scratch = Path(os.environ.get("TMPDIR", "")).resolve()
    if not os.environ.get("TMPDIR") or not scratch.is_relative_to(profile):
        pytest.fail("부모 profile TMPDIR 필요", pytrace=False)
    # worker가 새 소스만 import하고 후보에 bytecode를 쓰지 않도록 전달한다.
    with tempfile.TemporaryDirectory(prefix="s5-foreach-", dir=scratch) as local:
        spark = (SparkSession.builder.master("local[1]")
                 .appName("owned-s5-foreach-fixture")
                 .config("spark.ui.enabled", "false")
                 .config("spark.driver.host", "127.0.0.1")
                 .config("spark.driver.bindAddress", "127.0.0.1")
                 .config("spark.driver.memory", "512m")
                 .config("spark.sql.shuffle.partitions", "2")
                 .config("spark.task.maxFailures", "1")
                 .config("spark.sql.session.timeZone", "UTC")
                 .config("spark.local.dir", local)
                 .config("spark.executorEnv.PYTHONDONTWRITEBYTECODE", "1")
                 .config("spark.executorEnv.PYTHONPATH", str(Path.cwd() / "src"))
                 .getOrCreate())
        try:
            yield spark
        finally:
            spark.stop()


@pytest.fixture
def foreach_store(foreach_spark):
    """기존 OID/marker/relations/RESTRICT 검증을 재사용하는 별도 t2 소유 범위."""
    import psycopg
    from psycopg import sql
    from ingest.stream_store import create_stream_store
    from test_stream_store import _TABLES, _handle_oids, _identity, _relations

    # 별도 승인 runtime이 PG*를 주입한다. 비밀값/접속문자열을 코드에 capture하지 않는다.
    # nested factory의 closure에는 아래 비밀값이나 params dict가 들어가지 않는다.
    def connection_factory():
        import os
        import psycopg
        names = {"PGHOST": "host", "PGPORT": "port", "PGDATABASE": "dbname",
                 "PGUSER": "user", "PGPASSWORD": "password", "PGSSLMODE": "sslmode"}
        if not all(os.environ.get(k) for k in ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER")):
            raise RuntimeError("부모 PG runtime 주입 필요")
        try:
            return psycopg.connect(
                **{v: os.environ[k] for k, v in names.items() if k in os.environ},
                autocommit=True, connect_timeout=5)
        except psycopg.Error:
            raise RuntimeError("PG 연결 실패; 연결 정보 출력 생략") from None

    assert connection_factory.__closure__ is None
    connection = connection_factory()
    store = None
    identity = relations = None
    verified = False
    state = {"preserve": False}
    try:
        generation = uuid4().hex
        schema = "t2_" + uuid4().hex
        store = create_stream_store(
            connection, schema=schema, owner_token=str(uuid4()),
            query_name="foreach-" + generation, run_generation=generation,
            topic="shop.events.replay." + generation, start_offset=0,
            window_seconds=60, horizon_seconds=600, future_tolerance_seconds=300)
        identity = _identity(connection, schema)
        relations = _relations(connection, store.schema_oid)
        assert identity == (store.schema_oid, store.owner, store.marker, store.owner)
        tables = {name: oid for oid, name, kind, owner in relations if kind == "r"}
        assert set(tables) == set(_TABLES)
        assert _handle_oids(store) == tables
        assert all(kind in ("r", "i") and owner == store.owner
                   for _, _, kind, owner in relations)
        indexes = connection.execute(
            "SELECT indexrelid, indrelid FROM pg_catalog.pg_index "
            "WHERE indexrelid = ANY(%s::oid[])",
            ([oid for oid, _, kind, _ in relations if kind == "i"],)).fetchall()
        assert {r[0] for r in indexes} == {r[0] for r in relations if r[2] == "i"}
        assert all(table_oid in tables.values() for _, table_oid in indexes)
        verified = True
        yield connection, store, connection_factory, state
    except BaseException:
        # worker 오류에서 COMMIT 확정 여부를 추측하거나 자동 정리하지 않는다.
        state["preserve"] = True
        raise
    finally:
        try:
            if store is not None and not state["preserve"]:
                if not verified or connection.closed or connection.broken:
                    raise RuntimeError("소유/연결 미확인: 합성 스키마 보존")
                with connection.transaction():
                    if (_identity(connection, store.schema) != identity
                            or _relations(connection, store.schema_oid) != relations):
                        raise RuntimeError("소유/관계 변경: 합성 스키마 보존")
                    for table in _TABLES[1:] + ("progress",):
                        connection.execute(sql.SQL("DROP TABLE {} RESTRICT").format(
                            sql.Identifier(store.schema, table)))
                    connection.execute(sql.SQL("DROP SCHEMA {} RESTRICT").format(
                        sql.Identifier(store.schema)))
        finally:
            connection.close()


def _normalized_df(spark, store, offsets, *, physical=1, topic=None, partition=0,
                   wrong_generation_at=None):
    """Raw Kafka 파싱 없이 이미 정규화된 합성 static microbatch만 만든다."""
    from pyspark.sql.types import (StructType, StructField, StringType,
                                   LongType, BooleanType)
    schema = StructType([
        StructField("topic", StringType()), StructField("partition", LongType()),
        StructField("offset", LongType()), StructField("eid", StringType()),
        StructField("t_us", LongType()), StructField("kafka_ts_us", LongType()),
        StructField("cat", StringType()), StructField("bad", BooleanType()),
        StructField("gen", StringType()),
    ])
    rows = [(store.topic if topic is None else topic, partition, offset,
             "synthetic-" + str(offset), (120 + offset) * 1_000_000, 180_000_000, "fixture", False,
             "foreign-generation" if offset == wrong_generation_at else store.run_generation)
            for offset in offsets]
    return spark.createDataFrame(rows, schema).repartition(physical)


def _count_driver_factory(factory):
    """driver 호출만 세며 worker별 factory는 실제 새 연결을 반환한다."""
    calls = []

    def counted():
        from pyspark import TaskContext
        if TaskContext.get() is None:
            calls.append(1)
        return factory()

    return counted, calls


@_NATIVE
def test_native_foreach_stage_commit_replay_empty(foreach_spark, foreach_store):
    """복수 physical partition/chunk1 → 원자 commit → replay skip → 빈 commit."""
    from ingest.stream_foreach import make_stream_foreach_batch
    from test_stream_store import _snapshot
    connection, store, factory, _ = foreach_store
    counted, calls = _count_driver_factory(factory)
    callback = make_stream_foreach_batch(connection_factory=counted, store=store,
                                        stage_batch_size=1)
    assert calls == []
    df = _normalized_df(foreach_spark, store, range(4), physical=2)
    assert df.rdd.getNumPartitions() == 2
    assert callback(df, 0) == {"status": "committed", "commit_seq": 1, "count": 4}
    assert len(calls) == 1
    before = _snapshot(connection, store)
    assert len(before["received_records"]) == len(before["stream_events"]) == 4
    assert before["progress"][0]["next_offset"] == 4
    metrics = {(r["metric"], r["dim"]): r["value"] for r in before["stream_metrics"]}
    assert metrics == {("events", ""): 4, ("events_by_cat", "fixture"): 4}
    assert callback(df, 0) == {"status": "skipped", "commit_seq": 1}
    assert len(calls) == 2
    assert _snapshot(connection, store) == before
    empty = _normalized_df(foreach_spark, store, [], physical=2)
    assert callback(empty, 1) == {"status": "committed", "commit_seq": 2, "count": 0}
    assert len(calls) == 3
    after = _snapshot(connection, store)
    assert after["stream_metrics"] == before["stream_metrics"]
    ledger = sorted(after["batch_ledger"], key=lambda r: r["commit_seq"])
    assert [(r["lo"], r["hi"], r["count"], r["empty"]) for r in ledger] == [
        (0, 3, 4, False), (None, None, 0, True)]
    assert ledger[1]["f_prev_us"] == ledger[0]["f_new_us"] == ledger[1]["f_new_us"]


@_NATIVE
def test_native_foreach_worker_failure_keeps_partial_stage(foreach_spark, foreach_store):
    """첫 chunk는 실제 stage, 다음 세대 불일치는 실패하며 driver commit은 0회."""
    from ingest.stream_foreach import make_stream_foreach_batch
    from test_stream_store import _snapshot
    connection, store, factory, state = foreach_store
    counted, calls = _count_driver_factory(factory)
    callback = make_stream_foreach_batch(connection_factory=counted, store=store,
                                        stage_batch_size=1)
    before = _snapshot(connection, store)
    df = _normalized_df(foreach_spark, store, [0, 1], wrong_generation_at=1)
    # 한 executor의 정렬된 iterator에서 첫 chunk 커밋 후 다음 chunk를 거부한다.
    df = df.sortWithinPartitions("offset")
    state["preserve"] = True  # 실패 stage는 부모가 확인한다. 미확정 COMMIT 정리 금지.
    with pytest.raises(Exception):
        callback(df, 0)
    assert calls == []
    after = _snapshot(connection, store)
    assert [r["offset"] for r in after["stage_batch"]] == [0]
    assert after["stage_batch"][0]["record"]["gen"] == store.run_generation
    for table in ("progress", "received_records", "stream_events", "stream_metrics", "batch_ledger"):
        assert after[table] == before[table]


@_NATIVE
def test_native_foreach_foreign_scope_rejected_before_connection(foreach_spark, foreach_store):
    """다른 Kafka topic/partition은 driver 통계 단계에서 factory 호출 없이 거부한다."""
    from ingest.stream_foreach import make_stream_foreach_batch
    from test_stream_store import _snapshot
    connection, store, _, _ = foreach_store
    before = _snapshot(connection, store)
    calls = []

    def forbidden_factory():
        calls.append(1)
        raise AssertionError("잘못된 source 범위에서 DB 연결 시도")

    callback = make_stream_foreach_batch(connection_factory=forbidden_factory, store=store)
    assert calls == []
    for topic, partition in (("foreign.topic", 0), (store.topic, 1)):
        df = _normalized_df(foreach_spark, store, [0], topic=topic, partition=partition)
        with pytest.raises(ValueError):
            callback(df, 0)
        assert calls == []
    assert _snapshot(connection, store) == before
