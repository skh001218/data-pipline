"""등록 DW의 하루 증분 게시를 연결한다.

호출자는 4.2의 날짜 오름차순 및 단일 작성자 전제를 지킨다. daily_batch의
max_active_runs=1과 과거 날짜부터 순서대로 재실행하는 절차가 이 전제를 제공한다.
CLI와 API 실행에는 별도의 실데이터 실행 결정이 필요하다.
"""

import argparse
from collections.abc import Callable, Mapping
from contextlib import closing, contextmanager, ExitStack
from dataclasses import asdict
from datetime import date
from decimal import Decimal
from hashlib import sha256
import json
import os
from pathlib import Path
import re
from uuid import uuid4
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq

from psycopg import ClientCursor, connect, sql
from psycopg.rows import tuple_row

from lake_io import DatasetPolicy, LocalBackend, PartitionLock

from . import registered_candidate as registered
from . import silver
from .identity import source_event_id
from .pg_incremental_publish import read_registered_layout
from .pg_load import _COLUMNS, load_silver_rows
from .pg_publish import _creation_oids, _INSERT_ORDER, _MARKER, _schema_identities
from .publish_scope import _KEY_HELPERS
from .stage2_day_lake import SilverDayPublicationError
from .stage2_day_run import (
    BRONZE_RUN, SOURCE_FILE_ID, _Hold, _PG_OPTIONS, _PROFILE, _RUN_ID, _capture_dbt,
    _dbt_argv, _dbt_results, _error_details, _idle, _publish_silver, _relations,
    _save_publication_evidence, _secret_forms,
    _settings, _step, _table_count, _validate_lake_root, _write_receipt, _write_transaction,
)
from .stage3_monthly import check_completed_month
from .stage3_resource_guard import ResourceHold, check_execution_resources


_RANGE_END = date(2019, 10, 31)
_SOURCE_TABLE = "current_d"
_ROLES = ("source", "work", "candidate", "composite")


class _GateRejected(RuntimeError):
    """후보 검사를 통과하지 못해 게시 경로를 중단한다."""


def _previous_name(run_id):
    # PostgreSQL 식별자의 63바이트 한계를 지키고 원래 run ID는 registry에 기록한다.
    if len(run_id) <= 58:
        return f"prev_{run_id}"
    return f"prev_sha256_{sha256(run_id.encode('ascii')).hexdigest()[:51]}"


def _create_scratch(connection, owner, receipt):
    created = {}
    names = {role: f"t2_{uuid4().hex}" for role in _ROLES}
    with _write_transaction(connection) as cursor:
        for role, name in names.items():
            receipt["temporary_schemas"].append({
                "role": role, "name": name, "confirmed_created": False,
            })
            cursor.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(name)))
            with ClientCursor(connection) as comments:
                comments.execute(sql.SQL("COMMENT ON SCHEMA {} IS %s").format(
                    sql.Identifier(name),
                ), (_MARKER,))
            cursor.execute("SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = %s", (name,))
            created[name], = cursor.fetchone()
        _schema_identities(cursor, _creation_oids(tuple(names.values()), created), owner, names["work"])

    for entry in receipt["temporary_schemas"]:
        entry.update(
            oid=created[entry["name"]], owner_verified=True, marker=_MARKER, confirmed_created=True,
        )
    return names, created


def _inventory(cursor, schema_oid, owner, tables, kind="r"):
    objects = _relations(cursor, schema_oid)
    expected = dict.fromkeys(tables, kind)
    has_work_helpers = bool(_KEY_HELPERS.keys() & expected.keys())
    if has_work_helpers:
        expected.update((index, "i") for index, _ in _KEY_HELPERS.values())
    if "replace_keys" in expected:
        expected["replace_keys_pkey"] = "i"
    if objects.keys() != expected.keys() or any(
        (actual_kind, actual_owner, persistence) != (expected[name], owner, "p")
        for name, (actual_kind, _, actual_owner, persistence) in objects.items()
    ):
        raise ValueError("임시 관계의 정확한 이름·종류·소유자 집합이 다릅니다")
    if "replace_keys_pkey" in expected:
        cursor.execute("""
            SELECT EXISTS (
                SELECT 1 FROM pg_catalog.pg_index
                WHERE indexrelid = %s::oid AND indrelid = %s::oid
                  AND indisprimary AND indisvalid
            )
        """, (objects["replace_keys_pkey"][1], objects["replace_keys"][1]))
        if cursor.fetchone() != (True,):
            raise ValueError("replace_keys 기본키의 소유 관계가 다릅니다")
    if has_work_helpers:
        registered._work_index_oids(cursor, objects, owner)
    return objects


def _witness_scratch(connection, names, created, owner, scope, source_oid, receipt):
    work_tables = (*scope.work_relations, *_INSERT_ORDER)
    candidate_tables = (*_INSERT_ORDER, "replace_keys")
    with connection.cursor(row_factory=tuple_row) as cursor:
        _schema_identities(cursor, created, owner, "")
        receipt["candidate_event_rows"] = _table_count(
            cursor, names["candidate"], "fct_events", real=True,
        )
        if receipt["candidate_event_rows"] != receipt["copy_rows"]:
            raise ValueError("silver와 증분 후보 이벤트 행 수가 다릅니다")
        ledger = {
            names[role]: _inventory(cursor, created[names[role]], owner, tables, kind)
            for role, tables, kind in (
                ("source", (_SOURCE_TABLE,), "r"),
                ("work", work_tables, "r"),
                ("candidate", candidate_tables, "r"),
                ("composite", _INSERT_ORDER, "v"),
            )
        }
        if (ledger[names["source"]][_SOURCE_TABLE][1] != source_oid
                or any(ledger[scope.work_schema][name][1] != oid
                       for name, oid in scope.work_relations.items())
                or any(ledger[scope.work_schema][name][1] != oid
                       for name, oid in scope.work_indexes.items())):
            raise ValueError("작업 관계 또는 게시 키 인덱스 OID가 범위 준비 이후 바뀌었습니다")
    for entry in receipt["temporary_schemas"]:
        entry["relation_oids"] = {name: row[1] for name, row in ledger[entry["name"]].items()}
    return ledger


def _cleanup(connection, created, owner, ledger):
    _creation_oids(tuple(ledger), created)
    if ledger.keys() != created.keys():
        raise ValueError("정리 원장의 스키마 집합이 다릅니다")
    with _write_transaction(connection) as cursor:
        _schema_identities(cursor, created, owner, "")
        for name, relations in ledger.items():
            if _relations(cursor, created[name]) != relations:
                raise ValueError("정리 원장과 실제 관계가 다릅니다")
        for name, relations in ledger.items():
            for table, (kind, _, _, _) in sorted(relations.items()):
                relation = sql.Identifier(name, table)
                if kind == "r":
                    cursor.execute(sql.SQL("LOCK TABLE ONLY {} IN ACCESS EXCLUSIVE MODE").format(relation))
                elif kind == "v":
                    cursor.execute(sql.SQL("SELECT * FROM {} LIMIT 0").format(relation))
        _schema_identities(cursor, created, owner, "")
        if any(_relations(cursor, created[name]) != relations for name, relations in ledger.items()):
            raise ValueError("잠금 이후 임시 관계 OID가 바뀌었습니다")

        for relations in ledger.values():
            if _KEY_HELPERS.keys() & relations.keys():
                registered._work_index_oids(cursor, relations, owner)

        # 뷰 의존성을 먼저 해제하고 원장에 기록된 인덱스는 확인된 소속 표와 함께 정리한다.
        for kind, object_type in (("v", "VIEW"), ("r", "TABLE")):
            for name, relations in ledger.items():
                for table, (actual_kind, _, _, _) in relations.items():
                    if kind == actual_kind:
                        cursor.execute(sql.SQL("DROP {} {} RESTRICT").format(
                            sql.SQL(object_type), sql.Identifier(name, table),
                        ))
        for name in ledger:
            cursor.execute(sql.SQL("DROP SCHEMA {} RESTRICT").format(sql.Identifier(name)))


def _dbt_environment(settings, profiles):
    profiles.mkdir(mode=0o700)
    with (profiles / "profiles.yml").open("x", encoding="utf-8") as profile:
        profile.write(_PROFILE)
    return {
        "LANG": "C.UTF-8", "TMPDIR": os.environ["TMPDIR"], "PGOPTIONS": _PG_OPTIONS,
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false", "DO_NOT_TRACK": "1",
        "DBT_STAGE2_PROFILE": "stage2_fixture",
        "DBT_STAGE2_FIXTURE_PORT": str(settings["port"]),
        "DBT_STAGE2_FIXTURE_SSLMODE": settings["sslmode"],
        "DBT_ENV_SECRET_STAGE2_HOST": settings["host"],
        "DBT_ENV_SECRET_STAGE2_DB": settings["dbname"],
        "DBT_ENV_SECRET_STAGE2_ROLE": settings["user"],
        "DBT_ENV_SECRET_STAGE2_PASSWORD": settings["password"],
    }


def _run_fixed_dbt(command, scope, schema, run_id, profiles_dir, dbt_env, receipt):
    # DAY 공용 dbt 명령과 수집기를 사용하고, 실행 범위를 등록 작업 문맥에 결속한다.
    argv = _dbt_argv(command, scope.work_schema, run_id, profiles_dir)
    variables = json.loads(argv[-1])
    variables.update(
        stage2_source_table=scope.context_table,
        stage2_processed_date=scope.processed_date.isoformat(),
        stage2_range_end_date=scope.range_end_date.isoformat(),
    )
    # 실행 명령에서만 순서형 퍼널의 트랜잭션 로컬 설정을 요청한다.
    if command == "run":
        variables["stage3_ordered_funnel_execution"] = True
    argv[-1] = json.dumps(variables)
    env = {**dbt_env, "DBT_STAGE2_FIXTURE_SCHEMA": schema}
    # 이 일별 자식에만 유한 예산과 충돌하지 않는 소유 연결 태그를 부여한다.
    tag = "elp_s3_" + sha256(run_id.encode("ascii")).hexdigest()[:16] + "_dbt"
    env.update(ELP_STAGE3_DBT_CLIENT_TIMEOUT_SECONDS="1800",
               ELP_STAGE3_DBT_APPLICATION_NAME=tag,
               PGOPTIONS=_PG_OPTIONS + " -c application_name=" + tag)
    log_name = f"dbt-{schema}-{command}.log"
    evidence = receipt["dbt"][command] = {"log": f"dbt/{log_name}", "argv": argv}
    captured = {"stdout": bytearray(), "stderr": bytearray()}
    secrets = _secret_forms(env)
    pattern = re.compile(b"|".join(re.escape(secret) for secret in secrets)) if secrets else None
    try:
        with (profiles_dir / log_name).open("xb") as log:
            try:
                evidence["returncode"] = _capture_dbt(argv, profiles_dir, env, captured, evidence)
            finally:
                for stream, raw in captured.items():
                    data = bytes(raw)
                    if not evidence.get("child_reaped") or evidence.get("returncode", 0) < 0:
                        # 캡처가 중단되면 비밀값 일부가 잘린 마지막 줄도 보존하지 않는다.
                        data = data[:data.rfind(b"\n") + 1]
                    if pattern is not None:
                        data = pattern.sub(b"[REDACTED]", data)
                    log.write(stream.encode("ascii") + b"\n" + data + b"\n")
                log.flush()
                os.fsync(log.fileno())
        evidence.update(_dbt_results(captured["stdout"], captured["stderr"], command))
        evidence["passed"] = evidence["returncode"] == 0 and evidence["passed"]
    except Exception as error:
        raise _Hold("dbt_capture", error) from None
    if evidence["returncode"] < 0 or (command == "run" and evidence["returncode"] != 0):
        raise _Hold("dbt_exit", RuntimeError("dbt 쓰기 완료 여부를 확인할 수 없습니다"))
    if not evidence["passed"]:
        if command == "test":
            raise _GateRejected("합성 후보 검사 실패")
        raise _Hold("dbt_results", RuntimeError("고정 dbt 모델 검사 실패"))


def _publish_day(connection, settings, output, silver, day, end, run_id, receipt, before_publish=None):
    owner = settings["user"]
    with _step(receipt, "registered_layout"), connection.transaction():
        with connection.cursor(row_factory=tuple_row) as cursor:
            cursor.execute("SELECT current_user, pg_catalog.current_database()")
            if connection.info.user != owner or cursor.fetchone() != (owner, settings["dbname"]):
                raise ValueError("기대 DB와 소유 역할이 일치하지 않습니다")
            receipt["registered_layout"] = read_registered_layout(cursor, expected_owner=owner)

    with _step(receipt, "create_scratch"):
        names, created = _create_scratch(connection, owner, receipt)
    with _step(receipt, "copy_silver"), _write_transaction(connection) as cursor:
        _schema_identities(cursor, created, owner, names["source"])
        receipt["copy_rows"] = load_silver_rows(
            connection, silver.silver_rows, schema=names["source"], table=_SOURCE_TABLE,
        )
        if receipt["copy_rows"] != silver.silver_count:
            raise ValueError("silver와 COPY 행 수가 다릅니다")
        source_oid = _inventory(cursor, created[names["source"]], owner, (_SOURCE_TABLE,))[_SOURCE_TABLE][1]

    with _step(receipt, "prepare_scope"):
        scope = registered.prepare_registered_scope(
            connection, source_schema=names["source"], source_table=_SOURCE_TABLE,
            work_schema=names["work"], processed_date=day, range_end_date=end,
            created_schemas=created, expected_owner=owner,
        )
        prepared_layout = {key: dict(getattr(scope.layout, key)) for key in receipt["registered_layout"]}
        if prepared_layout != receipt["registered_layout"]:
            raise ValueError("등록 대상이 범위 준비 전에 바뀌었습니다")

    profiles = output / "dbt"
    dbt_env = _dbt_environment(settings, profiles)
    ledger = None

    def run_dbt(command, scope, schema, run_id, profiles_dir, dbt_env):
        nonlocal ledger
        if command == "test":
            ledger = _witness_scratch(connection, names, created, owner, scope, source_oid, receipt)
        with _step(receipt, f"dbt_{command}"):
            _run_fixed_dbt(command, scope, schema, run_id, profiles_dir, dbt_env, receipt)

    try:
        with _step(receipt, "build_candidate"):
            tested = registered.build_registered_candidate(
                connection, scope, candidate_schema=names["candidate"],
                composite_schema=names["composite"], created_schemas=created, expected_owner=owner,
                run_id=run_id, profiles_dir=profiles, dbt_env=dbt_env, dbt_runner=run_dbt,
            )
    except _GateRejected as error:
        receipt.update(_error_details(error))
    else:
        with _step(receipt, "publish"):
            previous = _previous_name(run_id)
            receipt["previous_schema"] = previous
            try:
                if before_publish is not None:
                    before_publish()
                result = registered.publish_tested_candidate(
                    connection, tested, previous_schema=previous, created_schemas=created,
                    expected_owner=owner, run_id=run_id,
                )
                receipt["publication"] = result
                status = result["status"]
                if (status not in {"published", "unpublished", "hold"}
                        or (status == "published" and (
                            result["previous_schema"] != previous
                            or result["previous_identity_confirmed"] is not True
                            or type(result["previous_schema_oid"]) is not int
                            or result["previous_schema_oid"] <= 0
                        ))):
                    raise ValueError("증분 게시 증거가 올바르지 않습니다")
            except Exception as error:
                raise _Hold("publish", error) from None
            receipt["status"] = status

    if receipt["status"] == "hold":
        return
    with _step(receipt, "cleanup"):
        if not _idle(connection) or ledger is None:
            raise _Hold("cleanup_ledger", RuntimeError("정리 원장을 확인할 수 없습니다"))
        # 삭제 전 증거를 보존한다. prev 스키마는 게시 커널이 등록하며 이 원장에 포함되지 않는다.
        _save_publication_evidence(output, receipt)
        _cleanup(connection, created, owner, ledger)
        receipt["cleanup"]["status"] = "removed"


def _numeric_quality_report(backend, reader_id, day, bronze, prepared):
    """확정된 두 차단값과 비차단 품질 지표만 새 lake 게시 전에 계산한다."""
    from datetime import timedelta
    import pyarrow.parquet as pq
    from . import silver

    denominator = bronze.input_count
    # 소비 경로는 원본 전체 집계를 넘기며 기존 호출은 보유한 원본에서 같은 값을 계산한다.
    missing_counts = getattr(bronze, "original_field_missing_counts", None)
    if missing_counts is None:
        missing_counts = {
            field: sum(silver._is_missing(row.get(field)) for row in bronze.rows)
            for field in silver._ORIGINAL_FIELDS
        }
    report = {
        "status": "hold" if (prepared.silver_count == 0 or prepared.quarantine_count * 100 > denominator) else "passed",
        "bronze_rows": denominator, "silver_rows": prepared.silver_count,
        "quarantine_rows": prepared.quarantine_count,
        "quarantine_rate": prepared.quarantine_count / denominator if denominator else None,
        "quarantine_reason_counts": dict(prepared.quarantine_reason_counts),
        "field_missing": {
            field: {"count": missing_counts[field], "denominator": denominator}
            for field in silver._ORIGINAL_FIELDS
        },
        "previous_day_change_rate": None, "previous_day_rows": None,
        "previous_day_observation": "unavailable",
    }
    # 전날 변화는 보고용이다. public 검증 읽기만 사용하며 임의 급변 임계값은 만들지 않는다.
    try:
        with backend.reading(reader_id, "silver_events", f"event_date={day - timedelta(days=1)}",
                             verify=True) as (_, files):
            previous = 0
            for path in files:
                with pq.ParquetFile(path) as parquet:
                    previous += parquet.metadata.num_rows
        report.update(previous_day_rows=previous, previous_day_observation="verified",
                      previous_day_change_rate=(prepared.silver_count - previous) / previous if previous else None)
    except Exception as error:
        report["previous_day_observation"] = "unavailable:" + type(error).__name__
    return report


def _check_silver_prior(root, day, run_id, prior_run):
    phase = "silver_prior_manifest"
    if prior_run is not None and (
        not isinstance(prior_run, str) or _RUN_ID.fullmatch(prior_run) is None or prior_run == run_id
    ):
        raise _Hold(phase, ValueError("이전 비교 버전은 새 run과 다른 유효 이름이어야 합니다"))

    # 활성 버전은 공개 메타데이터로만 확인한다. 보호된 스냅샷과 동등성 비교는 공용 게시가 수행한다.
    try:
        backend = LocalBackend(root, policy=DatasetPolicy("real"))
        partition = f"event_date={day.isoformat()}"
        manifests = (
            backend.manifest("silver_events", partition),
            backend.manifest("quarantine_silver", partition),
        )
    except Exception as error:
        raise _Hold(phase, error) from None

    versions = tuple(manifest.version if manifest is not None else None for manifest in manifests)
    if versions != (prior_run, prior_run):
        raise _Hold(phase, ValueError("두 활성 silver 버전이 명시 입력과 일치하지 않습니다"))


def _reuse_arguments(path, digest, prior, run_id):
    """선택 인자의 쌍과 공개 영수증 경로를 별칭 없이 제한한다."""
    if path is None and digest is None:
        return False
    try:
        if (not isinstance(path, Path) or not isinstance(digest, str)
                or re.fullmatch(r"[0-9a-f]{64}", digest) is None
                or not isinstance(prior, str) or _RUN_ID.fullmatch(prior) is None
                or prior == run_id):
            raise ValueError("재사용에는 영수증 경로·SHA256·명시 이전 run이 모두 필요합니다")
        if (not path.is_absolute() or path.name != "receipt.json" or path.parent.name != prior
                or any(part.lower().startswith(".env") for part in path.parts)
                or any(part in (".", "..") for part in path.parts)
                or any(p.is_symlink() for p in (path, *path.parents))
                or path.resolve(strict=True) != path or not path.is_file()):
            raise ValueError("재사용 영수증은 링크 없는 절대 공개 경로여야 합니다")
    except Exception as error:
        raise _Hold("reuse_silver_input", error) from None
    return True


@contextmanager
def _reuse_silver(root, settings, reader_id, day, prior, path, digest, receipt):
    """원 게시본을 두 잠금과 검증 pin으로 보호하며 COPY까지 스트리밍한다."""
    try:
        raw = path.read_bytes()
        if sha256(raw).hexdigest() != digest:
            raise ValueError("재사용 공개 영수증 SHA256이 입력 pin과 다릅니다")
        original = json.loads(raw)
        original_silver = original["silver"]
        inner = original_silver["receipt"]
        counts = inner["counts"]
        if (original["run_id"] != prior or original["processed_date"] != day.isoformat()
                or original_silver["status"] != "published"
                or inner["run_id"] != prior or inner["day"] != day.isoformat()
                or inner["stage"] != "complete" or inner["quality_gate"]["status"] != "passed"
                or inner["bronze_verified"] is not True
                or inner["source_file_id"] != SOURCE_FILE_ID
                or inner["expected_run_id"] != BRONZE_RUN
                or inner["bronze_run_id"] != BRONZE_RUN or inner["bronze_version"] != BRONZE_RUN
                or inner["equivalence"]["status"] != "passed"
                or not isinstance(inner["equivalence"]["prior_run"], str)
                or _RUN_ID.fullmatch(inner["equivalence"]["prior_run"]) is None
                or inner["equivalence"]["prior_run"] == prior):
            raise ValueError("원 silver 게시·출처·품질·동등성 증거가 다릅니다")
        if (any(type(counts[key]) is not int or counts[key] < 0
                for key in ("input", "silver", "quarantine", "retransmission"))
                or counts["silver"] <= 0 or counts["quarantine"] != 0
                or counts["input"] != counts["silver"] + counts["quarantine"] + counts["retransmission"]):
            raise ValueError("재사용 집계가 다르거나 0행 격리 범위를 벗어났습니다")
        expected_input = inner["expected_input_count"]
        if expected_input is not None and (type(expected_input) is not int or expected_input != counts["input"]):
            raise ValueError("원 기대 입력 행 수가 다릅니다")
        partition = f"event_date={day.isoformat()}"
        backend = LocalBackend(root, policy=DatasetPolicy("real"))
        datasets = inner["datasets"]
        names = sorted(("silver_events", "quarantine_silver"))
        if set(datasets) != set(names):
            raise ValueError("재사용 dataset 집합이 다릅니다")
        with ExitStack() as stack:
            lock_connection = stack.enter_context(connect(**settings, options=_PG_OPTIONS, autocommit=True))
            locks = {name: stack.enter_context(PartitionLock(lock_connection, name, partition)) for name in names}
            pinned = {}
            for name in names:
                output = datasets[name]
                expected = counts["silver"] if name == "silver_events" else counts["quarantine"]
                manifest, files = stack.enter_context(backend.reading(reader_id, name, partition, verify=True))
                if (output["status"] != "published" or output["verified"] is not True
                        or type(output["row_count"]) is not int or output["row_count"] != expected
                        or (manifest.dataset, manifest.partition, manifest.version) != (name, partition, prior)
                        or asdict(manifest) != output["manifest"]
                        or backend.manifest(name, partition) != manifest):
                    raise ValueError("현재 active와 원 게시 manifest가 다릅니다")
                total = 0
                if not files:
                    raise ValueError("검증할 공개 Parquet가 없습니다")
                for file in files:
                    with pq.ParquetFile(file) as parquet:
                        total += parquet.metadata.num_rows
                        if name == "silver_events":
                            _reuse_schema(parquet.schema_arrow)
                if total != expected:
                    raise ValueError("공개 Parquet footer 합계가 원 집계와 다릅니다")
                pinned[name] = (manifest, files)

            def assert_source():
                for name in names:
                    locks[name].assert_held()
                    if (backend.manifest(name, partition) != pinned[name][0]
                            or asdict(pinned[name][0]) != datasets[name]["manifest"]):
                        raise ValueError("재사용 중 active manifest가 바뀌었습니다")

            stream = {"count": 0, "eof": False}

            def before_publish():
                if not stream["eof"] or stream["count"] != counts["silver"]:
                    raise ValueError("게시 전에 재사용 스트림 EOF와 행 수를 확인할 수 없습니다")
                assert_source()

            def rows():
                actual = 0
                columns = [name for name, _ in _COLUMNS]
                for file in pinned["silver_events"][1]:
                    with pq.ParquetFile(file) as parquet:
                        _reuse_schema(parquet.schema_arrow)
                        for batch in parquet.iter_batches(batch_size=65536, columns=columns, use_threads=False):
                            for row in batch.to_pylist():
                                _reuse_row(row, day)
                                actual += 1
                                stream["count"] = actual
                                if actual > counts["silver"]:
                                    raise ValueError("재사용 스트림이 원 행 수를 초과했습니다")
                                yield row
                if actual != counts["silver"]:
                    raise ValueError("재사용 스트림 EOF 행 수가 다릅니다")
                # COPY 트랜잭션을 나가기 전에 원본 보호 상태를 다시 확인한다.
                assert_source()
                stream["eof"] = True

            assert_source()
            receipt["silver"] = {
                "status": "reused", "source_run_id": prior, "source_receipt": str(path),
                "source_receipt_sha256": digest, "receipt": inner,
            }
            try:
                yield SimpleNamespace(silver_rows=rows(), silver_count=counts["silver"], before_publish=before_publish)
            finally:
                assert_source()
    except _Hold:
        raise
    except Exception as error:
        raise _Hold("reuse_silver", error) from None


def _reuse_schema(schema):
    """COPY에 사용하는 공개 컬럼의 Arrow 타입을 변환 없이 확인한다."""
    expected = {name: pa.string() for name, _ in _COLUMNS}
    expected.update(source_record_no=pa.int64(), event_date=pa.date32(),
                    event_ts_utc=pa.timestamp("us", tz="UTC"), quality_flags=pa.list_(pa.string()))
    for name, wanted in expected.items():
        actual = schema.field(name).type
        if (name == "price" and not pa.types.is_decimal(actual)) or (name != "price" and actual != wanted):
            raise ValueError("재사용 공개 컬럼 타입이 다릅니다")


def _reuse_row(row, day):
    """정제 없이 필수 출처·시간·키를 검사하고 원래 값은 그대로 둔다."""
    if (row["data_origin"] != "real" or row["source_file_id"] != SOURCE_FILE_ID
            or row["event_date"] != day
            or row["source_event_id"] != source_event_id(SOURCE_FILE_ID, row["source_record_no"])
            or any(silver._is_missing(row.get(name)) for name in silver._REQUIRED_FIELDS)):
        raise ValueError("재사용 행의 출처·번호·필수값이 다릅니다")
    timestamp = silver._event_timestamp(row["event_time"])
    actual = row["event_ts_utc"]
    if (timestamp.date() != day or actual != timestamp or actual.tzinfo is None
            or actual.utcoffset().total_seconds() != 0
            or row["session_key"] != f"{row['user_id']}|{row['user_session']}"
            or row["event_type"] not in ("view", "cart", "purchase")
            or (row["price"] is not None and not isinstance(row["price"], Decimal))):
        raise ValueError("재사용 행의 UTC·세션·허용 이벤트·타입이 다릅니다")


def run_day(
    *,
    lake_root: Path,
    output_dir: Path,
    run_id: str,
    processed_date: date,
    range_end_date: date | None = None,
    equivalence_prior_run: str | None = None,
    reuse_silver_receipt: Path | None = None,
    reuse_silver_receipt_sha256: str | None = None,
    settings_provider: Callable[[], Mapping[str, str]] | None = None,
) -> dict:
    """호출자가 지정한 날짜와 run ID를 한 번 처리해 JSON 영수증을 반환한다."""
    receipt = {
        "run_id": run_id if isinstance(run_id, str) else None,
        "processed_date": processed_date.isoformat() if type(processed_date) is date else None,
        "range_end_date": range_end_date.isoformat() if type(range_end_date) is date else None,
        "status": "unpublished", "silver": {"status": "not_started"},
        "temporary_schemas": [], "dbt": {}, "steps": [], "cleanup": {"status": "not_started"},
    }
    try:
        if not isinstance(run_id, str) or _RUN_ID.fullmatch(run_id) is None:
            raise ValueError("run ID는 1~63자의 ASCII 이름이어야 합니다")
        if type(processed_date) is not date or type(range_end_date) is not date:
            if range_end_date is None:
                receipt["input_error"] = "range_end_date_required"
            raise ValueError("처리일 및 명시적인 범위 종료일이 필요합니다")
        if processed_date < date(2019, 10, 2):
            receipt["input_error"] = "processed_date_before_stage3"
            raise ValueError("Stage 3는 첫 게시 다음 날인 2019-10-02부터 처리합니다")
        if processed_date > range_end_date:
            receipt["input_error"] = "processed_date_after_range_end"
            raise ValueError("범위 종료일이 처리일보다 빠릅니다")
        if range_end_date != _RANGE_END:
            receipt["input_error"] = "range_end_date_outside_stage3"
            raise ValueError("승인된 Stage 3 적재 종료일은 2019-10-31입니다")
        reuse = _reuse_arguments(reuse_silver_receipt, reuse_silver_receipt_sha256,
                                 equivalence_prior_run, run_id)
        root = _validate_lake_root(lake_root)
        output = output_dir.resolve()
        if output.is_relative_to(root):
            raise ValueError("실행 증거는 lake 외부에 기록해야 합니다")
        output.mkdir(mode=0o700, parents=True, exist_ok=True)
        with (output / "receipt.json").open("xb") as stream:
            try:
                with _step(receipt, "monthly_split"):
                    receipt["monthly_split"] = {"status": "failed"}
                    monthly = check_completed_month(root)
                    if monthly["status"] != "already_complete":
                        raise RuntimeError("월 bronze 완료를 확인할 수 없습니다")
                    receipt["monthly_split"] = monthly
                with _step(receipt, "silver_prior_manifest"):
                    _check_silver_prior(root, processed_date, run_id, equivalence_prior_run)
                with _step(receipt, "settings"):
                    settings = (settings_provider if settings_provider is not None else _settings)()
                if reuse:
                    with _step(receipt, "silver_reuse"), _reuse_silver(
                        root, settings, run_id, processed_date, equivalence_prior_run,
                        reuse_silver_receipt, reuse_silver_receipt_sha256, receipt,
                    ) as prepared:
                        with closing(connect(**settings, options=_PG_OPTIONS)) as connection:
                            _publish_day(connection, settings, output, prepared, processed_date,
                                         range_end_date, run_id, receipt, before_publish=prepared.before_publish)
                else:
                    with _step(receipt, "silver"):
                        prepared = _publish_silver(
                            root, settings=settings, reader_id=run_id, source_file_id=SOURCE_FILE_ID,
                            expected_run_id=BRONZE_RUN, run_id=run_id, day=processed_date,
                            expected_input_count=None, equivalence_prior_run=equivalence_prior_run,
                            prepared_validator=_numeric_quality_report,
                        )
                        receipt["silver"].update(status="published", receipt=prepared["receipt"])
                    with closing(connect(**settings, options=_PG_OPTIONS)) as connection:
                        _publish_day(connection, settings, output, prepared["silver"], processed_date,
                                     range_end_date, run_id, receipt)
            except SilverDayPublicationError as error:
                receipt["silver"].update(status="failed", receipt=error.receipt)
                if "quality_gate" in error.receipt or error.receipt["stage"] == "equivalence_baseline":
                    receipt["status"] = "hold"
                if any(dataset["status"] != "not_published" for dataset in error.receipt["datasets"].values()):
                    receipt["status"] = "hold"
                receipt.update(_error_details(error))
            except BaseException as error:
                receipt.update(_error_details(error))
                if isinstance(error, _Hold) or receipt["temporary_schemas"]:
                    receipt["status"] = "hold"
            finally:
                if receipt["status"] == "hold" and receipt["cleanup"]["status"] != "removed":
                    receipt["cleanup"]["status"] = "preserved"
                _write_receipt(stream, receipt)
    except BaseException as error:
        receipt.update(_error_details(error))
        if isinstance(error, _Hold) or receipt["status"] == "published":
            receipt["status"] = "hold"
    return receipt


def main(argv=None):
    parser = argparse.ArgumentParser(description="승인된 Stage 3 날짜 증분 게시")
    parser.add_argument("--lake-root", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--equivalence-prior-run")
    parser.add_argument("--reuse-silver-receipt", type=Path)
    parser.add_argument("--reuse-silver-receipt-sha256")
    parser.add_argument("--processed-date", type=date.fromisoformat, required=True)
    parser.add_argument(
        "--range-end-date", type=date.fromisoformat, required=True,
        help="승인된 적재 종료일 2019-10-31",
    )
    args = parser.parse_args(argv)
    try:
        check_execution_resources()
    except ResourceHold:
        print("hold")
        return 1
    receipt = run_day(**vars(args))
    print(receipt["status"])
    return 0 if receipt["status"] == "published" else 1


if __name__ == "__main__":
    raise SystemExit(main())
