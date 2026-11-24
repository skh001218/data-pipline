"""실제 sink의 영속 트랜잭션 API와 고정 DB fixture."""
import importlib.util

def test_transaction_entrypoints_do_not_require_a_live_connection():
    """분류 함수만 존재하는 상태를 영속 sink로 간주하지 않는다."""
    assert importlib.util.find_spec('ingest.stream_store') is not None, '영속 트랜잭션 sink 모듈이 없다'
    from ingest.stream_store import create_stream_store, stage_stream_records, commit_stream_batch, finalize_stream
    assert all(callable(f) for f in [create_stream_store,stage_stream_records,commit_stream_batch,finalize_stream])


# 이 파일의 native 시험은 격리 PostgreSQL 트랜잭션 fixture에 한정한다.
# Kafka 장애 복구·Spark·전체 sink 통합 완료를 의미하지 않는다.
import copy
import os
from dataclasses import FrozenInstanceError
from uuid import uuid4

import pytest


_TABLES = ("progress", "stage_batch", "received_records", "stream_events",
           "stream_metrics", "batch_ledger")


def _relations(connection, schema_oid):
    """테이블뿐 아니라 인덱스 등 스키마의 모든 관계를 캡처한다."""
    return connection.execute(
        "SELECT oid, relname, relkind, pg_catalog.pg_get_userbyid(relowner) FROM pg_catalog.pg_class "
        "WHERE relnamespace = %s ORDER BY oid", (schema_oid,)
    ).fetchall()


def _identity(connection, schema):
    return connection.execute(
        "SELECT n.oid, pg_catalog.pg_get_userbyid(n.nspowner), "
        "pg_catalog.obj_description(n.oid, 'pg_namespace'), current_user "
        "FROM pg_catalog.pg_namespace n WHERE n.nspname = %s", (schema,)
    ).fetchone()


def _handle_oids(store):
    # 부모 고정 계약: 인덱스가 빠진 정확한 6개 테이블 dict이다.
    assert isinstance(store.relation_oids, dict)
    return dict(store.relation_oids)


def _snapshot(connection, store, tables=_TABLES):
    """합성 fixture의 명시한 6개 테이블만 읽는다."""
    from psycopg import sql
    result = {}
    for table in tables:
        rows = connection.execute(sql.SQL("SELECT to_jsonb(r) FROM {} AS r").format(
            sql.Identifier(store.schema, table))).fetchall()
        result[table] = sorted((row[0] for row in rows), key=repr)
    return result


@pytest.fixture
def native_store():
    """부모가 명시적으로 허용한 한 번의 합성 PG 시험에서만 연결한다."""
    if os.environ.get("PARENT_S5_PG_ONCE") != "1":
        pytest.skip("부모 전용 opt-in 필요: PARENT_S5_PG_ONCE=1")
    import psycopg
    from psycopg import sql
    from ingest.stream_store import create_stream_store

    # .env/설정 로더/서비스 파일은 읽지 않는다. 부모가 준비한 PG*만 받는다.
    names = {"PGHOST": "host", "PGPORT": "port", "PGDATABASE": "dbname",
             "PGUSER": "user", "PGPASSWORD": "password", "PGSSLMODE": "sslmode"}
    if not all(os.environ.get(k) for k in ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER")):
        pytest.fail("부모가 명시한 PGHOST/PGPORT/PGDATABASE/PGUSER 필요", pytrace=False)
    params = {v: os.environ[k] for k, v in names.items() if k in os.environ}
    try:
        connection = psycopg.connect(**params, autocommit=True, connect_timeout=5)
    except psycopg.Error:
        pytest.fail("부모 PG 연결 실패; 연결 정보 출력 생략", pytrace=False)
    schema = "t2_" + uuid4().hex
    generation = uuid4().hex
    owner_token = str(uuid4())
    store = None
    relations = None
    identity = None
    uncertain = False
    ownership_verified = False
    try:
        store = create_stream_store(
            connection, schema=schema, owner_token=owner_token,
            query_name="fixture-" + generation, run_generation=generation,
            topic="shop.events.replay." + generation, start_offset=0,
            window_seconds=60, horizon_seconds=600, future_tolerance_seconds=300,
        )
        assert store.schema == schema
        assert store.query_name == "fixture-" + generation
        assert store.run_generation == generation
        assert store.topic == "shop.events.replay." + generation
        assert store.partition == 0
        assert (store.window_us, store.horizon_us, store.future_tolerance_us) == (60_000_000, 600_000_000, 300_000_000)
        identity = _identity(connection, schema)
        relations = _relations(connection, store.schema_oid)
        assert identity == (store.schema_oid, store.owner, store.marker, store.owner)
        assert store.marker == "elp-stage5-owned:" + owner_token
        tables = {name: oid for oid, name, kind, owner in relations if kind == "r"}
        assert set(tables) == set(_TABLES)
        assert _handle_oids(store) == tables
        assert all(kind in ("r", "i") and owner == store.owner
                   for _, _, kind, owner in relations)
        # 인덱스도 반드시 캡처한 6개 테이블에 종속되어야 한다.
        indexes = connection.execute(
            "SELECT indexrelid, indrelid FROM pg_catalog.pg_index "
            "WHERE indexrelid = ANY(%s::oid[])",
            ([oid for oid, _, kind, _ in relations if kind == "i"],)
        ).fetchall()
        assert {r[0] for r in indexes} == {r[0] for r in relations if r[2] == "i"}
        assert all(table_oid in tables.values() for _, table_oid in indexes)
        ownership_verified = True
        yield connection, store
    except (psycopg.OperationalError, psycopg.InterfaceError):
        uncertain = True
        raise RuntimeError("PG 결과 불명: 합성 스키마 보존, 부모 확인 필요") from None
    finally:
        try:
            if store is not None:
                if not ownership_verified:
                    raise RuntimeError("생성 소유 검증 미완료: 삭제 중단, 합성 스키마 보존")
                if uncertain or connection.closed or connection.broken:
                    raise RuntimeError("결과 불명/연결 손실: 합성 스키마 보존")
                # OID·소유·표식·전체 관계 allowlist를 삭제 트랜잭션 안에서 재확인한다.
                with connection.transaction():
                    if (identity is None or relations is None
                            or _identity(connection, schema) != identity
                            or _relations(connection, store.schema_oid) != relations):
                        raise RuntimeError("소유/관계 미확인: 삭제 중단, 합성 스키마 보존")
                    for table in _TABLES[1:] + ("progress",):
                        connection.execute(sql.SQL("DROP TABLE {} RESTRICT").format(
                            sql.Identifier(schema, table)))
                    connection.execute(sql.SQL("DROP SCHEMA {} RESTRICT").format(
                        sql.Identifier(schema)))
        finally:
            connection.close()


def _record(store, offset, *, bad=False):
    return dict(offset=offset, eid="synthetic-" + str(offset), t_us=(120 + offset) * 1_000_000,
                kafka_ts_us=180_000_000, cat="fixture", bad=bad, gen=store.run_generation)


def _commit(connection, store, batch_id, lo=None, hi=None, count=0):
    from ingest.stream_store import commit_stream_batch
    return commit_stream_batch(connection, store, batch_id=batch_id,
                               driver_min=lo, driver_max=hi, driver_count=count)


def _refused(call, expected=ValueError):
    with pytest.raises(expected):
        call()


def test_native_pg_idempotent_aggregation_and_finalize(native_store):
    """고정 정답: 같은 창 전체 재집계·멱등 장부·종료 경계를 확인한다."""
    from ingest.stream_store import stage_stream_records, finalize_stream
    connection, store = native_store
    with pytest.raises((FrozenInstanceError, AttributeError, TypeError)):
        store.schema = "stream_changed"
    row = _record(store, 0)
    original = copy.deepcopy(row)
    assert stage_stream_records(connection, store, batch_id=0, records=[row, row]) == {
        "status": "staged", "count": 1}
    assert stage_stream_records(connection, store, batch_id=0, records=[row]) == {
        "status": "staged", "count": 1}
    assert row == original
    assert len(_snapshot(connection, store)["stage_batch"]) == 1
    before = _snapshot(connection, store)
    _refused(lambda: stage_stream_records(connection, store, batch_id=0,
                                         records=[dict(row, cat="conflict")]))
    assert _snapshot(connection, store) == before
    _refused(lambda: stage_stream_records(connection, store, batch_id=1,
        records=[_record(store, 1), dict(_record(store, 1), cat="conflict")]))
    assert _snapshot(connection, store) == before
    assert _commit(connection, store, 0, 0, 0, 1)["status"] == "committed"
    assert stage_stream_records(connection, store, batch_id=0, records=[row])["status"] == "already_committed"
    stage_stream_records(connection, store, batch_id=1, records=[_record(store, 1)])
    assert _commit(connection, store, 1, 1, 1, 1)["status"] == "committed"
    state = _snapshot(connection, store)
    metrics = {(r["window_start_us"], r["metric"], r["dim"]):
               (r["value"], r["finalized"]) for r in state["stream_metrics"]}
    assert metrics == {(120_000_000, "events", ""): (2, False),
                       (120_000_000, "events_by_cat", "fixture"): (2, False)}
    assert len(state["stream_events"]) == 2
    expected_records = [_record(store, 0), _record(store, 1)]
    for table in ("received_records", "stream_events"):
        assert sorted((r["record"] for r in state[table]), key=lambda r: r["offset"]) == expected_records
    assert sorted(r["classification"] for r in state["received_records"]) == ["accepted", "accepted"]
    assert state["progress"][0]["time_unit"] == "us"
    assert state["progress"][0]["boundary_us"] == -479_000_000
    assert _commit(connection, store, 0, 999, 999, 1)["status"] == "skipped"
    assert _snapshot(connection, store) == state
    assert finalize_stream(connection, store, end_offset_exclusive=3)["status"] == "not_ready"
    pending = _snapshot(connection, store)
    assert pending["progress"][0]["end_offset_exclusive"] == 3
    _refused(lambda: finalize_stream(connection, store, end_offset_exclusive=4))
    assert _snapshot(connection, store) == pending
    stage_stream_records(connection, store, batch_id=2, records=[_record(store, 2, bad=True)])
    assert _commit(connection, store, 2, 2, 2, 1)["status"] == "committed"
    assert _commit(connection, store, 3)["status"] == "committed"
    state = _snapshot(connection, store)
    assert state["stream_metrics"] == pending["stream_metrics"]
    assert state["progress"][0]["time_unit"] == "us"
    assert state["progress"][0]["boundary_us"] == -479_000_000
    assert state["progress"][0]["max_event_time_us"] == 121_000_000
    assert state["progress"][0]["next_offset"] == 3
    ledger = sorted(state["batch_ledger"], key=lambda r: r["commit_seq"])
    assert [(r["lo"], r["hi"], r["count"], r["empty"]) for r in ledger] == [
        (0, 0, 1, False), (1, 1, 1, False), (2, 2, 1, False), (None, None, 0, True)]
    assert [(r["f_prev_us"], r["f_new_us"]) for r in ledger] == [
        (None, -480_000_000), (-480_000_000, -479_000_000),
        (-479_000_000, -479_000_000), (-479_000_000, -479_000_000)]
    assert len({r["commit_seq"] for r in ledger}) == 4
    assert sorted(r["classification"] for r in state["received_records"]) == [
        "accepted", "accepted", "malformed"]
    assert finalize_stream(connection, store, end_offset_exclusive=3)["status"] == "finalized"
    final = _snapshot(connection, store)
    assert final["progress"][0]["boundary_us"] == 180_000_000
    assert final["progress"][0]["status"] == "finalized"
    assert all(r["finalized"] for r in final["stream_metrics"])
    assert finalize_stream(connection, store, end_offset_exclusive=3)["status"] == "already"
    assert _commit(connection, store, 0)["status"] == "skipped"
    _refused(lambda: _commit(connection, store, 4))
    _refused(lambda: stage_stream_records(connection, store, batch_id=4, records=[]))
    assert _snapshot(connection, store) == final


class _AfterLedgerError(RuntimeError):
    pass


class _CursorAfterLedger:
    """실제 커서를 그대로 실행한 뒤 장부 INSERT 직후에만 예외를 주입한다."""
    def __init__(self, cursor, owner):
        self._cursor = cursor
        self._owner = owner

    def __getattr__(self, name):
        return getattr(self._cursor, name)

    def __enter__(self):
        self._cursor.__enter__()
        return self

    def __exit__(self, *args):
        return self._cursor.__exit__(*args)

    def execute(self, query, params=None, **kwargs):
        self._cursor.execute(query, params, **kwargs)
        self._owner.after(query)
        return self


class _ConnectionAfterLedger:
    """카운터/SQL 모사가 아니라 실제 connection.transaction을 위임한다."""
    def __init__(self, connection):
        self._connection = connection
        self.fired = False

    def __getattr__(self, name):
        return getattr(self._connection, name)

    def cursor(self, *args, **kwargs):
        return _CursorAfterLedger(self._connection.cursor(*args, **kwargs), self)

    def execute(self, query, params=None, **kwargs):
        cursor = self._connection.execute(query, params, **kwargs)
        self.after(query)
        return cursor

    def after(self, query):
        from psycopg import sql
        text = query.as_string(self._connection) if isinstance(query, sql.Composable) else str(query)
        if not self.fired and text.lstrip().upper().startswith("INSERT INTO") and "batch_ledger" in text:
            self.fired = True
            raise _AfterLedgerError("합성 fixture: ledger INSERT 후 Python 예외")


def test_native_pg_ledger_tail_exception_rolls_back(native_store):
    """장부까지 실행한 진짜 트랜잭션의 rollback과 stage 보존을 대조한다."""
    from ingest.stream_store import stage_stream_records
    connection, store = native_store
    stage_stream_records(connection, store, batch_id=0, records=[_record(store, 0)])
    before = _snapshot(connection, store)
    wrapped = _ConnectionAfterLedger(connection)
    with pytest.raises(_AfterLedgerError):
        _commit(wrapped, store, 0, 0, 0, 1)
    assert wrapped.fired
    assert _snapshot(connection, store) == before
    # 자동 retry 없이 부모 fixture가 명시적으로 정상 커밋을 한 번 호출한다.
    assert _commit(connection, store, 0, 0, 0, 1)["status"] == "committed"
    after = _snapshot(connection, store)
    assert after["stage_batch"] == before["stage_batch"]
    assert len(after["received_records"]) == len(after["stream_events"]) == len(after["batch_ledger"]) == 1
    assert after["progress"][0]["next_offset"] == 1
    assert {r["value"] for r in after["stream_metrics"]} == {1}


def test_native_pg_range_generation_oid_and_schema_fail_closed(native_store):
    """불일치 입력/교체 OID/기존 schema는 게시하지 않고 원본을 보존한다."""
    from psycopg import sql
    from psycopg.errors import DuplicateSchema
    from ingest.stream_store import stage_stream_records, create_stream_store
    connection, store = native_store
    rows = [_record(store, 0)]
    original = copy.deepcopy(rows)
    before = _snapshot(connection, store)
    _refused(lambda: stage_stream_records(connection, store, batch_id=0,
        records=rows + [dict(_record(store, 1), gen="foreign-generation")]))
    assert rows == original
    assert _snapshot(connection, store) == before
    stage_stream_records(connection, store, batch_id=0, records=rows)
    staged = _snapshot(connection, store)
    _refused(lambda: _commit(connection, store, 0, 0, 1, 2))
    assert _snapshot(connection, store) == staged
    # production은 idle 연결만 받으므로 DDL을 확정한 뒤 실제 교체 OID를 검사한다.
    import psycopg
    original_identity = _identity(connection, store.schema)
    original_relations = _relations(connection, store.schema_oid)
    replacement_verified = False
    uncertain = False
    try:
        with connection.transaction():
            connection.execute(sql.SQL("ALTER TABLE {} RENAME TO stage_original").format(
                sql.Identifier(store.schema, "stage_batch")))
            connection.execute(sql.SQL("CREATE TABLE {} (LIKE {} INCLUDING ALL)").format(
                sql.Identifier(store.schema, "stage_batch"), sql.Identifier(store.schema, "stage_original")))
            replacement_relations = _relations(connection, store.schema_oid)
            owned_tables = {name: oid for oid, name, kind, owner in replacement_relations if kind == "r"}
            assert owned_tables["stage_original"] == store.relation_oids["stage_batch"]
            assert owned_tables["stage_batch"] != owned_tables["stage_original"]
            assert all(owner == store.owner for _, _, _, owner in replacement_relations)
        replacement_verified = True
        changed = _snapshot(connection, store)
        _refused(lambda: _commit(connection, store, 0, 0, 0, 1), RuntimeError)
        assert _snapshot(connection, store) == changed
    except (psycopg.OperationalError, psycopg.InterfaceError):
        uncertain = True
        raise
    finally:
        # 교체 시험이 생성한 정확한 관계 집합을 확인할 때만 원래 테이블을 복구한다.
        if replacement_verified and not uncertain and not connection.closed and not connection.broken:
            with connection.transaction():
                if (_identity(connection, store.schema) != original_identity
                        or _relations(connection, store.schema_oid) != replacement_relations):
                    raise RuntimeError("교체 fixture 소유 불명: 복구/삭제 중단")
                connection.execute(sql.SQL("DROP TABLE {} RESTRICT").format(
                    sql.Identifier(store.schema, "stage_batch")))
                connection.execute(sql.SQL("ALTER TABLE {} RENAME TO stage_batch").format(
                    sql.Identifier(store.schema, "stage_original")))
            assert _relations(connection, store.schema_oid) == original_relations
    assert _snapshot(connection, store) == staged
    identity = _identity(connection, store.schema)
    relations = _relations(connection, store.schema_oid)
    before = _snapshot(connection, store)
    _refused(lambda: create_stream_store(
        connection, schema=store.schema, owner_token=str(uuid4()),
        query_name=store.query_name, run_generation=store.run_generation,
        topic=store.topic, start_offset=0, window_seconds=60,
        horizon_seconds=600, future_tolerance_seconds=300), DuplicateSchema)
    assert _identity(connection, store.schema) == identity
    assert _relations(connection, store.schema_oid) == relations
    assert _snapshot(connection, store) == before


def test_native_pg_microsecond_timestamp_precision(native_store):
    """부모 전용: bigint와 UTC 표현의 1µs/999999µs를 독립 리터럴로 대조한다."""
    from datetime import datetime, timezone
    from psycopg import sql
    from ingest.stream_store import stage_stream_records

    connection, store = native_store
    records = [dict(_record(store, 0), t_us=120_000_001, kafka_ts_us=180_000_001),
               dict(_record(store, 1), t_us=120_999_999, kafka_ts_us=180_999_999)]
    stage_stream_records(connection, store, batch_id=0, records=records)
    assert _commit(connection, store, 0, 0, 1, 2)['status'] == 'committed'
    utc = timezone.utc
    # 기대 시각은 생산 변환 함수나 datetime 산술로 계산하지 않는다.
    expected = [
        (120_000_001, 180_000_001, datetime(1970, 1, 1, 0, 2, 0, 1, tzinfo=utc),
         datetime(1970, 1, 1, 0, 3, 0, 1, tzinfo=utc)),
        (120_999_999, 180_999_999, datetime(1970, 1, 1, 0, 2, 0, 999999, tzinfo=utc),
         datetime(1970, 1, 1, 0, 3, 0, 999999, tzinfo=utc)),
    ]
    for table in ('stage_batch', 'received_records'):
        rows = connection.execute(sql.SQL(
            'SELECT t_us, kafka_ts_us, event_ts, kafka_ts FROM {} ORDER BY "offset"'
        ).format(sql.Identifier(store.schema, table))).fetchall()
        assert rows == expected
    events = connection.execute(sql.SQL(
        'SELECT event_time_us, event_time FROM {} ORDER BY "offset"'
    ).format(sql.Identifier(store.schema, 'stream_events'))).fetchall()
    assert events == [(120_000_001, datetime(1970, 1, 1, 0, 2, 0, 1, tzinfo=utc)),
                      (120_999_999, datetime(1970, 1, 1, 0, 2, 0, 999999, tzinfo=utc))]
    progress = connection.execute(sql.SQL(
        'SELECT time_unit, max_event_time_us, boundary_us, max_event_time, boundary FROM {}'
    ).format(sql.Identifier(store.schema, 'progress'))).fetchone()
    assert progress == ('us', 120_999_999, -479_000_001,
                        datetime(1970, 1, 1, 0, 2, 0, 999999, tzinfo=utc),
                        datetime(1969, 12, 31, 23, 52, 0, 999999, tzinfo=utc))
    ledger = connection.execute(sql.SQL(
        'SELECT f_prev_us, f_new_us, f_prev, f_new FROM {}'
    ).format(sql.Identifier(store.schema, 'batch_ledger'))).fetchone()
    assert ledger == (None, -479_000_001, None,
                      datetime(1969, 12, 31, 23, 52, 0, 999999, tzinfo=utc))
    metrics = connection.execute(sql.SQL(
        'SELECT window_start_us, window_end_us, window_start, window_end FROM {} ORDER BY metric'
    ).format(sql.Identifier(store.schema, 'stream_metrics'))).fetchall()
    assert metrics == [(120_000_000, 180_000_000,
                        datetime(1970, 1, 1, 0, 2, tzinfo=utc),
                        datetime(1970, 1, 1, 0, 3, tzinfo=utc))] * 2
    state = _snapshot(connection, store)
    assert [r['record'] for r in sorted(state['received_records'], key=lambda r: r['offset'])] == records
    # LIKE INCLUDING ALL도 generated 열을 복제한다. 기존 교체 OID 시험은 정확한
    # 관계 원장 대조와 DROP ... RESTRICT를 그대로 유지하며 우회 정리를 하지 않는다.


def _assert_input_raw_roundtrip(connection, store, raw_records):
    """새 부모 input fixture만 호출: bytea와 JSONB의 전 raw 키를 독립 비교한다."""
    import base64
    import json
    from datetime import datetime, timezone
    from psycopg import sql

    expected = []
    for offset, (key, value) in enumerate(raw_records):
        # 원문 고정 fixture의 기대값이며 production parser를 호출하지 않는다.
        payload = json.loads(value) if offset in (0, 2, 3) else None
        expected.append(dict(
            offset=offset, eid="a" * 64 if offset == 0 else None,
            t_us=120_000_001 if offset == 0 else None, kafka_ts_us=180_001_000,
            cat="__missing_category_id__" if offset == 0 else None,
            bad=offset != 0, gen=store.run_generation,
            raw_key_b64=None if key is None else base64.b64encode(key).decode("ascii"),
            raw_value_b64=None if value is None else base64.b64encode(value).decode("ascii"),
            kafka_timestamp_ms=180001, wire_payload_json=payload,
            event_type="purchase" if offset == 0 else None, data_origin="replay"))
    for table in ("stage_batch", "received_records"):
        rows = connection.execute(sql.SQL(
            'SELECT record, raw_key, raw_value, t_us, kafka_ts_us, event_ts, kafka_ts '
            'FROM {} ORDER BY "offset"'
        ).format(sql.Identifier(store.schema, table))).fetchall()
        assert len(rows) == 5
        for offset, (record, key, value, t_us, kafka_ts_us, event_ts, kafka_ts) in enumerate(rows):
            # DB의 JSON 문자열만 역직렬화한다. 기대 dict는 고정 JSON bytes에서 왔다.
            actual = dict(record)
            encoded_payload = actual["wire_payload_json"]
            assert encoded_payload is None or isinstance(encoded_payload, str)
            actual["wire_payload_json"] = (None if encoded_payload is None
                                            else json.loads(encoded_payload))
            assert actual == expected[offset]
            assert (None if key is None else bytes(key),
                    None if value is None else bytes(value)) == raw_records[offset]
            assert t_us == (120_000_001 if offset == 0 else None)
            assert kafka_ts_us == 180_001_000
            assert event_ts == (datetime(1970, 1, 1, 0, 2, 0, 1, tzinfo=timezone.utc)
                                if offset == 0 else None)
            assert kafka_ts == datetime(1970, 1, 1, 0, 3, 0, 1000, tzinfo=timezone.utc)
    state = _snapshot(connection, store)
    assert [(r["offset"], r["classification"]) for r in sorted(
        state["received_records"], key=lambda r: r["offset"])] == [
            (0, "accepted"), (1, "malformed"), (2, "malformed"),
            (3, "malformed"), (4, "malformed")]
    assert state["stream_events"][0]["record"]["event_type"] == "purchase"
    assert json.loads(state["stream_events"][0]["record"]["wire_payload_json"])["price"] == "001.2300"
    assert {(r["metric"], r["dim"], r["value"]) for r in state["stream_metrics"]} == {
        ("events", "", 1), ("events_by_cat", "__missing_category_id__", 1)}
    # 다음 metadata 검증에는 실제 저장된 문자열 record를 사용한다.
    return [r["record"] for r in sorted(state["received_records"], key=lambda r: r["offset"])]


def _assert_input_raw_rejections(connection, store, good):
    """부모 native 전용: metadata 오류 때 기존 6표가 불변인지 확인한다."""
    from ingest.stream_store import stage_stream_records
    before = _snapshot(connection, store)
    defects = [dict(good, data_origin="real"), dict(good, kafka_timestamp_ms=True),
               dict(good, kafka_timestamp_ms=-1), dict(good, kafka_timestamp_ms=180000),
               dict(good, kafka_timestamp_ms="180001"), dict(good, raw_key_b64="%%%"),
               dict(good, raw_value_b64="YQ==\n"), dict(good, raw_value_b64=1),
               dict(good, wire_payload_json={}), dict(good, event_type=1)]
    for name in ("raw_key_b64", "raw_value_b64", "kafka_timestamp_ms",
                 "wire_payload_json", "event_type", "data_origin"):
        partial = dict(good)
        del partial[name]
        defects.append(partial)
    for record in defects:
        with pytest.raises(ValueError):
            stage_stream_records(connection, store, batch_id=1,
                                 records=[dict(record, offset=5)])
        assert _snapshot(connection, store) == before
