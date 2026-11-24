"""원문 선게시 계약: 순수 검사와 부모 전용 새 native 세 건을 분리한다."""
import importlib.util
import os
from pathlib import Path
import subprocess
import sys

import pytest


def test_raw_prepublication_entrypoints_exist():
    """부모 missingmodule RED의 정본 노드를 유지한다."""
    assert importlib.util.find_spec("ingest.stream_raw") is not None, "원문 선게시·동등재사용 접점이 없다"
    from ingest.stream_raw import (raw_partition_name, publish_raw_kafka_batch,
                                   make_raw_preserving_foreach_batch)
    assert raw_partition_name("gen20261123a", 0, 0) == "rg=gen20261123a.b=0.kp=0"
    assert callable(publish_raw_kafka_batch) and callable(make_raw_preserving_foreach_batch)


@pytest.mark.parametrize("generation,batch,partition,expected", [
    ("g", 0, 0, "rg=g.b=0.kp=0"),
    ("Az09_-", 17, 9, "rg=Az09_-.b=17.kp=9"),
    ("_", 100, 10, "rg=_.b=100.kp=10"),
    ("g", 9223372036854775807, 2147483647,
     "rg=g.b=9223372036854775807.kp=2147483647"),
])
def test_raw_partition_exact_flat_mapping(generation, batch, partition, expected):
    """논리 tuple을 축약·수선 없이 정본 십진수 물리키로 보존한다."""
    from ingest.stream_raw import raw_partition_name
    assert raw_partition_name(generation, batch, partition) == expected


_BAD_IDENTITIES = [
    ("", 0, 0), (None, 0, 0), (True, 0, 0), (1, 0, 0),
    ("g.x", 0, 0), ("g=x", 0, 0), ("g/x", 0, 0), ("한글", 0, 0),
    ("g\n", 0, 0), (" g", 0, 0), ("g\x00", 0, 0),
    ("g", True, 0), ("g", False, 0), ("g", -1, 0), ("g", "00", 0),
    ("g", "01", 0), ("g", "0", 0), ("g", 1.0, 0), ("g", None, 0),
    ("g", 0, True), ("g", 0, False), ("g", 0, -1), ("g", 0, "00"),
    ("g", 0, "0"), ("g", 0, 1.0), ("g", 0, None),
    ("g", 9223372036854775808, 0), ("g", 0, 2147483648),
    ("g" * 233, 0, 0), ("g" * 256, 0, 0),
    ("g" * 200, 9223372036854775807, 2147483647),
]


def test_staging_public_signature_preserves_legacy_default():
    """함수 서명만 확인하며 backend 생성이나 lake 접근은 하지 않는다."""
    import inspect
    from lake_io.local import LocalBackend
    parameter = inspect.signature(LocalBackend.staging_dir).parameters["exclusive"]
    assert parameter.kind is inspect.Parameter.KEYWORD_ONLY
    assert parameter.default is False


@pytest.mark.parametrize("generation,batch,partition", _BAD_IDENTITIES)
def test_raw_partition_invalid_identity_fails_closed(generation, batch, partition):
    from ingest.stream_raw import raw_partition_name
    with pytest.raises(ValueError):
        raw_partition_name(generation, batch, partition)


@pytest.mark.parametrize("generation,batch,partition", _BAD_IDENTITIES)
def test_raw_publish_invalid_identity_before_any_resource(generation, batch, partition):
    """실패 인자는 backend·DF·잠금 factory에 접근하기 전에 거부한다."""
    from ingest.stream_raw import publish_raw_kafka_batch
    calls = []

    def forbidden_lock(*args, **kwargs):
        calls.append(1)
        raise AssertionError("잘못된 설정으로 잠금 요청")

    with pytest.raises(ValueError):
        publish_raw_kafka_batch(object(), object(), run_generation=generation,
                                query_name="independent-query", batch_id=batch,
                                kafka_partition=partition, lock_factory=forbidden_lock)
    assert calls == []


@pytest.mark.parametrize("generation", ["bad.gen", "bad=gen", "", "g" * 256])
def test_raw_wrapper_invalid_generation_before_factory(generation):
    """설정 entry에서도 같은 generation 규칙을 닫힌 방식으로 적용한다."""
    from types import SimpleNamespace
    from ingest.stream_raw import make_raw_preserving_foreach_batch
    calls = []

    def forbidden(*args, **kwargs):
        calls.append(1)
        raise AssertionError("설정 검증 중 외부 접근")

    store = SimpleNamespace(run_generation=generation, query_name="independent-query",
                            partition=0, topic="shop.events.replay." + generation)
    with pytest.raises(ValueError):
        make_raw_preserving_foreach_batch(backend=object(), lock_factory=forbidden,
                                          connection_factory=forbidden, store=store)
    assert calls == []


def test_raw_import_and_factory_are_lazy_without_settings_or_native_imports():
    """새 Python에서 native import·설정 읽기·접속을 차단한 채 실제 factory를 생성한다."""
    code = r'''
import builtins, importlib.abc, os, sys
from types import SimpleNamespace
class BlockNative(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'pyspark','pyarrow','psycopg','dotenv','settings'}:
            raise AssertionError('금지된 import')
sys.meta_path.insert(0, BlockNative())
def forbidden(*args, **kwargs):
    raise AssertionError('지연 경계 밖 자원/설정 접근')
class NoSettings(dict):
    __getitem__ = get = __contains__ = __iter__ = forbidden
os.environ = NoSettings()
os.getenv = forbidden
original_open = builtins.open
def guarded_open(file, *args, **kwargs):
    if str(file).endswith('.env'):
        forbidden()
    return original_open(file, *args, **kwargs)
builtins.open = guarded_open
from ingest.stream_raw import make_raw_preserving_foreach_batch, raw_partition_name
assert raw_partition_name('g',0,0) == 'rg=g.b=0.kp=0'
store = SimpleNamespace(run_generation='g',query_name='independent-query',
                        topic='shop.events.replay.g',partition=0)
callback = make_raw_preserving_foreach_batch(backend=object(),lock_factory=forbidden,
                                            connection_factory=forbidden,store=store)
assert callable(callback)
print('lazy import/factory verified')
'''
    result = subprocess.run([sys.executable, "-B", "-c", code],
                            cwd=Path(__file__).resolve().parents[1],
                            env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src"),
                                 "PYTHONDONTWRITEBYTECODE": "1"},
                            text=True, capture_output=True, timeout=20)
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "lazy import/factory verified"


# 새 native는 아래 세 노드뿐이다. 기본 SKIP은 실행 성공을 뜻하지 않는다.
_NATIVE = pytest.mark.skipif(
    os.environ.get("PARENT_S5_RAW_ONCE") != "1",
    reason="부모 전용 PARENT_S5_RAW_ONCE=1 필요; RAW native 미실행",
)
# 함수 fixture만 가져오므로 기존 native 노드를 수집하거나 실행하지 않는다.
from test_stream_foreach import foreach_spark  # noqa: E402,F401


def _require(condition, message):
    """실패 시 opaque 원문·접속정보가 pytest assert repr에 노출되지 않게 한다."""
    if not condition:
        pytest.fail(message, pytrace=False)


def _parent_connection():
    """부모 runtime에서만 PG 환경을 읽는다. 비밀값 closure는 만들지 않는다."""
    import psycopg
    names = {"PGHOST": "host", "PGPORT": "port", "PGDATABASE": "dbname",
             "PGUSER": "user", "PGPASSWORD": "password", "PGSSLMODE": "sslmode"}
    if not all(os.environ.get(k) for k in ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER")):
        raise RuntimeError("부모 PG runtime 주입 필요")
    try:
        return psycopg.connect(**{v: os.environ[k] for k, v in names.items() if k in os.environ},
                               autocommit=True, connect_timeout=5)
    except psycopg.Error:
        raise RuntimeError("PG 연결 실패; 연결 정보 출력 생략") from None


@pytest.fixture
def raw_runtime(foreach_spark):
    """새 TMPDIR 소유 lake와 정확한 6표/OID/rolname/marker 검증을 함께 관리한다."""
    if os.environ.get("PARENT_S5_RAW_ONCE") != "1":
        pytest.skip("부모 RAW opt-in 필요")
    from contextlib import contextmanager
    from uuid import uuid4
    from psycopg import sql
    from ingest.stream_store import create_stream_store
    from lake_io.local import LocalBackend
    from lake_io.lock import PartitionLock
    from lake_io.policy import DatasetPolicy
    from test_stream_store import _TABLES, _handle_oids, _identity, _relations

    scratch = Path(os.environ.get("TMPDIR", "")).resolve()
    profile = Path("/home/skh/.hermes/profiles/ub370-ube0c").resolve()
    _require(bool(os.environ.get("TMPDIR")) and scratch.is_relative_to(profile),
             "부모의 새 소유 TMPDIR 필요")
    root = scratch / ("s5-raw-" + uuid4().hex)
    root.mkdir(exist_ok=False)
    backend = LocalBackend(root, policy=DatasetPolicy("real"))
    # 예상 HOLD를 포함한 세 사례 모두 증거를 남긴다. 예상 밖 실패도 자동 삭제하지 않는다.
    state = {"preserve": True}
    connection = _parent_connection()

    def executor_connection_factory():
        """tests 모듈 참조 없이 by-value 전달되며 비밀값은 worker runtime에서만 읽는다."""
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

    assert executor_connection_factory.__closure__ is None
    store = identity = relations = None
    verified = False

    @contextmanager
    def lock_factory(dataset, partition):
        from pyspark import TaskContext
        _require(TaskContext.get() is None, "잠금 연결은 driver에서만 허용")
        with _parent_connection() as dedicated:
            with PartitionLock(dedicated, dataset, partition) as lock:
                yield lock

    try:
        token = str(uuid4())
        generation = uuid4().hex
        store = create_stream_store(
            connection, schema="t2_" + uuid4().hex, owner_token=token,
            query_name="raw-fixture-" + generation, run_generation=generation,
            topic="shop.events.replay." + generation, start_offset=0,
            window_seconds=60, horizon_seconds=600, future_tolerance_seconds=300)
        identity = _identity(connection, store.schema)
        relations = _relations(connection, store.schema_oid)
        # pg_get_userbyid의 이름과 OID를 혼동하지 않고 실제 rolname으로 대조한다.
        actor = connection.execute(
            "SELECT oid, rolname FROM pg_catalog.pg_roles WHERE rolname = current_user").fetchone()
        _require(actor is not None and type(actor[0]) is int and actor[1] == store.owner,
                 "owner rolname 검증 실패")
        _require(identity == (store.schema_oid, actor[1], store.marker, actor[1]),
                 "schema OID/owner/marker 검증 실패")
        _require(store.marker == "elp-stage5-owned:" + token, "소유 marker 불일치")
        tables = {name: oid for oid, name, kind, owner in relations if kind == "r"}
        _require(set(tables) == set(_TABLES) and _handle_oids(store) == tables,
                 "정확한 6표/OID 검증 실패")
        _require(all(kind in ("r", "i") and owner == actor[1]
                     for _, _, kind, owner in relations), "관계 owner 검증 실패")
        indexes = connection.execute(
            "SELECT indexrelid, indrelid FROM pg_catalog.pg_index "
            "WHERE indexrelid = ANY(%s::oid[])",
            ([oid for oid, _, kind, _ in relations if kind == "i"],)).fetchall()
        _require({r[0] for r in indexes} == {r[0] for r in relations if r[2] == "i"}
                 and all(table_oid in tables.values() for _, table_oid in indexes),
                 "index OID/소속 검증 실패")
        verified = True
        yield foreach_spark, connection, store, backend, lock_factory, executor_connection_factory, state
    except BaseException:
        state["preserve"] = True
        raise
    finally:
        try:
            # 예상 실패나 COMMIT 불명은 schema와 lake 모두 증거로 남긴다.
            if store is not None and not state["preserve"]:
                _require(verified and not connection.closed and not connection.broken,
                         "소유/연결 미확인: 증거 보존")
                with connection.transaction():
                    _require(_identity(connection, store.schema) == identity
                             and _relations(connection, store.schema_oid) == relations,
                             "소유/관계 변경: RESTRICT 정리 중단")
                    for table in _TABLES[1:] + ("progress",):
                        connection.execute(sql.SQL("DROP TABLE {} RESTRICT").format(
                            sql.Identifier(store.schema, table)))
                    connection.execute(sql.SQL("DROP SCHEMA {} RESTRICT").format(
                        sql.Identifier(store.schema)))
            # lake는 성공 시에도 부모 검토용으로 남기며 자동 삭제하지 않는다.
        finally:
            connection.close()


def _raw_expected_read(backend, receipt, store, records, *, first_offset=0):
    """reading이 준 목록만 pin 안에서 읽고 독립 상수와 바이트를 대조한다."""
    import json
    from uuid import uuid4
    import pyarrow.parquet as pq
    columns = ["topic", "kafka_partition", "offset", "key_bytes", "value_bytes",
               "log_append_time_ms", "kafka_ts_us", "data_origin", "query_name",
               "batch_id", "run_generation"]
    with backend.reading("test-raw-" + uuid4().hex, "bronze_stream",
                         receipt["partition"], verify=True) as (manifest, files):
        _require(manifest.version == receipt["version"], "원문 version 불일치")
        paths = [Path(p) for p in files]
        sidecars = [p for p in paths if p.name == "identity.json"]
        _require(len(sidecars) == 1, "identity sidecar 개수 불일치")
        identity = json.loads(sidecars[0].read_text())
        _require(identity == dict(dataset="bronze_stream", partition=receipt["partition"],
                                  run_generation=store.run_generation, batch_id=receipt["batch_id"],
                                  kafka_partition=0, query_name=store.query_name,
                                  data_origin="replay"), "논리 tuple/identity 불일치")
        parquet = [p for p in paths if p.suffix == ".parquet"]
        _require(bool(parquet), "빈 배치에도 schema 있는 Parquet 필요")
        seen = set()
        for path in parquet:
            with pq.ParquetFile(path) as reader:
                _require(reader.schema_arrow.names == columns, "정확한 원문 11열 필요")
                for batch in reader.iter_batches(batch_size=2):
                    for row in batch.to_pylist():
                        offset = row["offset"]
                        _require(type(offset) is int and offset not in seen
                                 and first_offset <= offset < first_offset + len(records),
                                 "offset 집합/중복 불일치")
                        key, value = records[offset - first_offset]
                        expected = dict(topic=store.topic, kafka_partition=0, offset=offset,
                                        key_bytes=key, value_bytes=value,
                                        log_append_time_ms=180001, kafka_ts_us=180001000,
                                        data_origin="replay", query_name=store.query_name,
                                        batch_id=receipt["batch_id"], run_generation=store.run_generation)
                        _require(row == expected, "원문 bytes/null/정수시각/tuple 불일치")
                        seen.add(offset)
        _require(seen == set(range(first_offset, first_offset + len(records))),
                 "원문 offset 누락")
        return tuple(paths)


def _pg_raw_roundtrip(connection, store, records):
    """소유 PG의 bytea를 고정 bytes와 대조하며 실패 출력에는 원문을 싣지 않는다."""
    from psycopg import sql
    for table in ("stage_batch", "received_records"):
        rows = connection.execute(sql.SQL(
            'SELECT "offset", raw_key, raw_value, kafka_ts_us FROM {} ORDER BY "offset"'
        ).format(sql.Identifier(store.schema, table))).fetchall()
        _require(len(rows) == 5, "실 PG 원문 5행 필요")
        for expected_offset, (offset, key, value, kafka_ts_us) in enumerate(rows):
            actual = (None if key is None else bytes(key),
                      None if value is None else bytes(value))
            _require(offset == expected_offset and actual == records[expected_offset]
                     and kafka_ts_us == 180001000, "실 PG bytes/null/offset/정수시각 불일치")


def _receipt(result, store, batch_id, count, status):
    receipt = result["raw"]
    required = {"status", "dataset", "partition", "version", "run_generation", "batch_id",
                "kafka_partition", "query_name", "row_count"}
    assert required <= receipt.keys()
    assert receipt["status"] == status
    assert receipt["dataset"] == "bronze_stream"
    assert receipt["partition"] == f"rg={store.run_generation}.b={batch_id}.kp=0"
    assert receipt["run_generation"] == store.run_generation
    assert receipt["batch_id"] == batch_id
    assert receipt["kafka_partition"] == 0
    assert receipt["query_name"] == store.query_name
    assert receipt["row_count"] == count
    return receipt


@_NATIVE
def test_raw_native_publish_reuse_hold_and_preserve_versions(raw_runtime, monkeypatch):
    """부모 신규 1: 실 선게시→PG→동등 reuse와 변조 HOLD, legacy/exclusive 경계."""
    from pyspark.sql import functions as F
    from ingest.stream_raw import make_raw_preserving_foreach_batch, publish_raw_kafka_batch
    from test_stream_input import _fixed_raw_records, _raw_kafka_df
    from test_stream_foreach import _count_driver_factory
    from test_stream_store import _snapshot
    spark, connection, store, backend, locks, factory, state = raw_runtime

    # 빈 legacy stage는 재호출 가능하지만 exclusive는 같은 빈 경로도 거부한다.
    collision_key = f"rg={store.run_generation}.b=99.kp=0"
    legacy = backend.staging_dir("bronze_stream", collision_key, "test-legacy")
    assert backend.staging_dir("bronze_stream", collision_key, "test-legacy") == legacy
    with pytest.raises(FileExistsError):
        backend.staging_dir("bronze_stream", collision_key, "test-legacy", exclusive=True)
    exclusive = backend.staging_dir("bronze_stream", collision_key, "test-exclusive", exclusive=True)
    with pytest.raises(FileExistsError):
        backend.staging_dir("bronze_stream", collision_key, "test-exclusive", exclusive=True)
    assert exclusive.is_dir()
    stages, publications = [], []
    original_stage, original_publish = backend.staging_dir, backend.publish

    def checked_stage(dataset, partition, run_id, *, exclusive=False):
        path = original_stage(dataset, partition, run_id, exclusive=exclusive)
        if exclusive:
            # RAW의 새 생성만 센다. public publish는 이 소유 경로를 기본 옵션으로 재확인한다.
            stages.append(path)
        else:
            _require(path in stages, "publish 재확인은 이미 배타 생성한 소유 staging만 허용")
        return path

    def counted_publish(*args, **kwargs):
        publications.append(1)
        return original_publish(*args, **kwargs)

    monkeypatch.setattr(backend, "staging_dir", checked_stage)
    monkeypatch.setattr(backend, "publish", counted_publish)
    records = _fixed_raw_records(store.run_generation)
    records[1] = (None, b"")  # null/empty value도 독립 bytes 기대값에 포함한다.
    df = _raw_kafka_df(spark, store, records)
    counted, driver_calls = _count_driver_factory(factory)
    callback = make_raw_preserving_foreach_batch(backend=backend, lock_factory=locks,
                                                connection_factory=counted, store=store,
                                                stage_batch_size=1)
    assert driver_calls == []
    first = callback(df, 0)
    receipt = _receipt(first, store, 0, 5, "published")
    assert first["sink"] == {"status": "committed", "commit_seq": 1, "count": 5}
    files = _raw_expected_read(backend, receipt, store, records)
    _pg_raw_roundtrip(connection, store, records)
    before = _snapshot(connection, store)
    repeated = callback(df, 0)
    assert _receipt(repeated, store, 0, 5, "reused")["version"] == receipt["version"]
    assert repeated["sink"] == {"status": "skipped", "commit_seq": 1}
    assert len(stages) == len(publications) == 1
    _require(_snapshot(connection, store) == before, "reuse에서 6표 변경")
    assert len(driver_calls) == 2

    # 실제 새 배치가 게시되어도 이전 manifest와 version 파일은 남는다.
    next_df = df.withColumn("offset", F.col("offset") + F.lit(5))
    second = callback(next_df, 1)
    second_receipt = _receipt(second, store, 1, 5, "published")
    assert second_receipt["version"] != receipt["version"]
    _raw_expected_read(backend, second_receipt, store, records, first_offset=5)
    assert backend.manifest("bronze_stream", receipt["partition"]).version == receipt["version"]
    assert all(p.is_file() for p in files)
    _raw_expected_read(backend, receipt, store, records)
    stable = _snapshot(connection, store)
    stage_count, publish_count = len(stages), len(publications)
    state["preserve"] = True  # 예상 HOLD의 schema/lake 증거는 부모가 검토한다.
    changed = list(records)
    changed[0] = (b"different", changed[0][1])
    for candidate, query in [(_raw_kafka_df(spark, store, changed), store.query_name),
                             (df, "another-query"),
                             (df.filter(F.col("offset") != 0), store.query_name),
                             (df.withColumn("topic", F.lit("foreign.topic")), store.query_name),
                             (df.withColumn("timestamp", F.timestamp_millis(F.lit(180002))), store.query_name)]:
        with pytest.raises(ValueError, match="HOLD"):
            publish_raw_kafka_batch(backend, candidate, run_generation=store.run_generation,
                                    query_name=query, batch_id=0, kafka_partition=0,
                                    lock_factory=locks)
        _require(_snapshot(connection, store) == stable, "HOLD 후 6표 변경")
        assert backend.manifest("bronze_stream", receipt["partition"]).version == receipt["version"]
        assert (len(stages), len(publications)) == (stage_count, publish_count)

    # 빈 배치도 identity와 스키마가 남으며 재호출에서 게시하지 않는다.
    empty = df.limit(0)
    empty_first = callback(empty, 2)
    empty_receipt = _receipt(empty_first, store, 2, 0, "published")
    _raw_expected_read(backend, empty_receipt, store, [])
    n = len(stages), len(publications)
    empty_again = callback(empty, 2)
    assert _receipt(empty_again, store, 2, 0, "reused")["version"] == empty_receipt["version"]
    assert (len(stages), len(publications)) == n


@_NATIVE
def test_raw_native_foreign_generation_published_before_udf_failure(raw_runtime):
    """부모 신규 2: foreign payload 원문이 먼저 남고 UDF 실패 뒤 6표는 불변이다."""
    from ingest.stream_raw import make_raw_preserving_foreach_batch
    from test_stream_input import _fixed_raw_records, _raw_kafka_df
    from test_stream_foreach import _count_driver_factory
    from test_stream_store import _snapshot
    spark, connection, store, backend, locks, factory, state = raw_runtime
    key, value = _fixed_raw_records(store.run_generation)[0]
    records = [(key, value.replace(store.run_generation.encode("ascii"), b"foreign-generation"))]
    before = _snapshot(connection, store)
    counted, calls = _count_driver_factory(factory)
    callback = make_raw_preserving_foreach_batch(backend=backend, lock_factory=locks,
                                                connection_factory=counted, store=store)
    assert calls == []
    state["preserve"] = True
    with pytest.raises(Exception):
        callback(_raw_kafka_df(spark, store, records), 0)
    assert calls == []
    _require(_snapshot(connection, store) == before, "foreign UDF 실패 후 6표 변경")
    physical = f"rg={store.run_generation}.b=0.kp=0"
    manifest = backend.manifest("bronze_stream", physical)
    assert manifest is not None
    _raw_expected_read(backend, dict(partition=physical, version=manifest.version, batch_id=0),
                       store, records)


@_NATIVE
def test_raw_native_public_publish_failure_stops_normalization_and_sink(raw_runtime, monkeypatch):
    """부모 신규 3: 실 staging 뒤 publish 예외가 그대로 전파되고 이전 게시가 보호된다."""
    import ingest.stream_input as stream_input
    from ingest.stream_raw import make_raw_preserving_foreach_batch, publish_raw_kafka_batch
    from test_stream_input import _fixed_raw_records, _raw_kafka_df
    from test_stream_foreach import _count_driver_factory
    from test_stream_store import _snapshot
    spark, connection, store, backend, locks, factory, state = raw_runtime
    records = _fixed_raw_records(store.run_generation)
    df = _raw_kafka_df(spark, store, records)
    old = publish_raw_kafka_batch(backend, df, run_generation=store.run_generation,
                                  query_name=store.query_name, batch_id=0, kafka_partition=0,
                                  lock_factory=locks)
    old_files = _raw_expected_read(backend, old, store, records)
    before = _snapshot(connection, store)
    normalized, staged = [], []
    original_stage = backend.staging_dir

    def stage(dataset, partition, run_id, *, exclusive=False):
        _require(exclusive is True, "RAW staging은 exclusive=True 필수")
        path = original_stage(dataset, partition, run_id, exclusive=exclusive)
        staged.append(path)
        return path

    def forbidden_normalize(*args, **kwargs):
        normalized.append(1)
        raise AssertionError("원문 실패 전에 정규화 호출")

    failure = RuntimeError("injected public publish failure")

    def failing_publish(dataset, partition, run_id, *, lock):
        lock.assert_held()
        _require(lock.held, "실 publish 실패 주입 시 잠금 필요")
        _require(bool(staged) and (staged[-1] / "identity.json").is_file()
                 and any((staged[-1] / "records").glob("*.parquet")),
                 "실 원문 staging 이후에만 실패 주입")
        raise failure

    monkeypatch.setattr(backend, "staging_dir", stage)
    monkeypatch.setattr(backend, "publish", failing_publish)
    monkeypatch.setattr(stream_input, "normalize_kafka_batch", forbidden_normalize)
    counted, calls = _count_driver_factory(factory)
    callback = make_raw_preserving_foreach_batch(backend=backend, lock_factory=locks,
                                                connection_factory=counted, store=store)
    state["preserve"] = True
    with pytest.raises(RuntimeError) as caught:
        callback(df, 1)
    assert caught.value is failure
    assert calls == normalized == []
    _require(_snapshot(connection, store) == before, "publish 실패 후 6표 변경")
    assert backend.manifest("bronze_stream", f"rg={store.run_generation}.b=1.kp=0") is None
    assert backend.manifest("bronze_stream", old["partition"]).version == old["version"]
    assert all(path.is_file() for path in old_files)
    _raw_expected_read(backend, old, store, records)
