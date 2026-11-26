"""승인된 2019-10-01 첫 게시의 silver, PG 후보, 소유 임시 정리를 연결한다."""

import argparse
from contextlib import closing, contextmanager
from datetime import date
import json
import os
from pathlib import Path
import re
import runpy
import selectors
import signal
import subprocess
import sys
from time import monotonic
from urllib.parse import quote, quote_plus
from uuid import uuid4


DAY = date(2019, 10, 1)
BRONZE_RUN = "stage1-oct-full-001"
SOURCE_FILE_ID = "cb9a926bfe9317ed07044aa185f44771795e0d00489907bdd036ca434cacc4a8"
EXPECTED_INPUT_COUNT = 1_244_245
_TARGETS = ("ops", "core", "marts")
_WORK_TABLES = ("current_d", "session_index_previous")
_PG_OPTIONS = (
    "-c statement_timeout=120000 -c lock_timeout=5000 -c search_path=pg_catalog "
    "-c DateStyle=ISO,YMD"
)
_CONFIG_PROJECT = Path("/home/skh/projects/ecommerce-log-data-platform")
_RUN_ID = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}")
_SUMMARY = re.compile(
    r"Done\. PASS=(?P<PASS>\d+) WARN=(?P<WARN>\d+) ERROR=(?P<ERROR>\d+) "
    r"SKIP=(?P<SKIP>\d+) NO-OP=(?P<NO_OP>\d+) TOTAL=(?P<TOTAL>\d+)"
)
_PROFILE = """stage2_fixture:
  target: fixture
  outputs:
    fixture:
      type: postgres
      host: "{{ env_var('DBT_ENV_SECRET_STAGE2_HOST') }}"
      dbname: "{{ env_var('DBT_ENV_SECRET_STAGE2_DB') }}"
      user: "{{ env_var('DBT_ENV_SECRET_STAGE2_ROLE') }}"
      password: "{{ env_var('DBT_ENV_SECRET_STAGE2_PASSWORD') }}"
      port: "{{ env_var('DBT_STAGE2_FIXTURE_PORT') | int }}"
      sslmode: "{{ env_var('DBT_STAGE2_FIXTURE_SSLMODE') }}"
      schema: "{{ env_var('DBT_STAGE2_FIXTURE_SCHEMA') }}"
      threads: 1
      connect_timeout: 5
      retries: 0
"""


class _Hold(RuntimeError):
    """쓰기 결과를 확인할 수 없어 객체와 증거를 보존한다."""

    def __init__(self, phase, error, rollback_error=None):
        self.phase = phase
        self.error = error
        self.rollback_error = rollback_error


def _settings():
    # 기존 프로젝트의 기존 loader를 실제 CLI 경로에서만 호출한다.
    env = runpy.run_path(str(_CONFIG_PROJECT / "tests" / "conftest.py"))["load_env"]()
    settings = {
        "host": "127.0.0.1",
        "port": env.get("POSTGRES_PORT", "55432"),
        "dbname": env["POSTGRES_DB"],
        "user": env["POSTGRES_USER"],
        "password": env["POSTGRES_PASSWORD"],
        "sslmode": "prefer",
        "connect_timeout": 5,
    }
    if settings["port"] != "55432" or not all(settings.values()):
        raise ValueError("기존 loopback PG 설정이 올바르지 않습니다")
    if any(os.environ.get(key) for key in ("PGHOSTADDR", "PGSERVICE")):
        raise ValueError("loopback PG 경로와 충돌하는 접속 설정입니다")
    return settings


def _publish_silver(lake_root, *, settings, reader_id, source_file_id, expected_run_id, run_id,
                    day, expected_input_count, equivalence_prior_run=None, prepared_validator=None):
    # 두 게시 동안 전용 autocommit 잠금 연결을 유지하고 반환 뒤 정확히 닫는다.
    from psycopg import connect
    from lake_io import DatasetPolicy

    from .stage2_day_lake import SilverDayBackend, publish_silver_day

    with connect(**settings, options=_PG_OPTIONS, autocommit=True) as lock_connection:
        backend = SilverDayBackend(
            lake_root, policy=DatasetPolicy("real"), lock_connection=lock_connection,
        )
        return publish_silver_day(
            backend, reader_id=reader_id, source_file_id=source_file_id,
            expected_run_id=expected_run_id, run_id=run_id, day=day,
            expected_input_count=expected_input_count,
            equivalence_prior_run=equivalence_prior_run,
            prepared_validator=prepared_validator,
        )


def _idle(connection):
    from psycopg.pq import PipelineStatus, TransactionStatus

    return (
        not connection.closed and connection.info.transaction_status == TransactionStatus.IDLE
        and connection.info.pipeline_status == PipelineStatus.OFF
    )


@contextmanager
def _write_transaction(connection):
    from psycopg.pq import TransactionStatus

    if not _idle(connection):
        raise _Hold("idle", RuntimeError())
    try:
        with connection.cursor() as cursor:
            cursor.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            yield cursor
            if connection.info.transaction_status != TransactionStatus.INTRANS:
                raise RuntimeError("쓰기 트랜잭션 상태가 올바르지 않습니다")
    except BaseException as error:
        try:
            connection.rollback()
            if not _idle(connection):
                raise RuntimeError("롤백 후 유휴 상태를 확인할 수 없습니다")
        except BaseException as rollback_error:
            raise _Hold("rollback", error, rollback_error) from None
        raise

    # COMMIT을 보낸 뒤에는 rollback으로 성공 여부를 추정할 수 없다.
    try:
        with connection.cursor() as cursor:
            cursor.execute("COMMIT", prepare=False)
            if cursor.statusmessage != "COMMIT" or not _idle(connection):
                raise RuntimeError("COMMIT 응답을 확인할 수 없습니다")
    except BaseException as error:
        raise _Hold("commit", error) from None


def _names(cursor, names):
    cursor.execute(
        "SELECT nspname::text FROM pg_catalog.pg_namespace WHERE nspname::text = ANY(%s)",
        (list(names),),
    )
    return sorted(name for (name,) in cursor.fetchall())


def _relations(cursor, oid):
    cursor.execute(
        """
        SELECT relname::text, relkind, oid, pg_catalog.pg_get_userbyid(relowner), relpersistence
        FROM pg_catalog.pg_class WHERE relnamespace = %s::oid
        """,
        (oid,),
    )
    return {name: (kind, relation_oid, owner, persistence)
            for name, kind, relation_oid, owner, persistence in cursor.fetchall()}


class _PgDay:
    """실행 중 생성·커밋이 확인된 두 t2만 수명 기록에 올린다."""

    def __init__(self, settings, receipt):
        self.settings = settings
        self.owner = settings["user"]
        self.receipt = receipt
        self.connection = None
        self.created = {}
        self.work = None
        self.candidate = None
        self.loaded = False
        self.built = False

    @contextmanager
    def _read(self):
        from psycopg import connect

        # 물리 연결을 닫아 읽기 전용 스냅샷을 끝낸다.
        with closing(connect(**self.settings, options=_PG_OPTIONS)) as connection:
            with connection.cursor() as cursor:
                cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                self._identity(connection, cursor)
                yield cursor

    def _identity(self, connection, cursor):
        cursor.execute("SELECT current_user, pg_catalog.current_database()")
        if (connection.info.user != self.owner
                or cursor.fetchone() != (self.owner, self.settings["dbname"])):
            raise RuntimeError("전용 접속의 DB와 역할이 일치하지 않습니다")

    def preflight(self):
        with self._read() as cursor:
            existing = _names(cursor, _TARGETS)
            self.receipt["preflight"] = {"read_only": True, "present": existing}
            if existing:
                raise RuntimeError("첫 게시의 영속 대상 이름이 이미 존재합니다")

    def _create_schema(self, role):
        from psycopg import ClientCursor, sql

        from .pg_publish import _MARKER, _schema_identities

        name = f"t2_{uuid4().hex}"
        attempt = {"role": role, "name": name, "confirmed_created": False}
        self.receipt["temporary_schemas"].append(attempt)
        with _write_transaction(self.connection) as cursor:
            cursor.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(name)))
            with ClientCursor(self.connection) as comments:
                comments.execute(sql.SQL("COMMENT ON SCHEMA {} IS %s").format(
                    sql.Identifier(name),
                ), (_MARKER,))
            cursor.execute("SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = %s", (name,))
            oid, = cursor.fetchone()
            _schema_identities(cursor, {name: oid}, self.owner, name)
            attempt.update(oid=oid, marker=_MARKER, owner_verified=True)

        self.created[name] = oid
        attempt["confirmed_created"] = True
        return name

    def prepare(self, rows, run_id, output):
        from psycopg import connect, sql

        from .pg_first_publish import _candidate_relations
        from .pg_load import load_silver_rows
        from .pg_publish import _schema_identities

        with _step(self.receipt, "pg_connect"):
            self.connection = connect(**self.settings, options=_PG_OPTIONS, autocommit=True)
            with self.connection.cursor() as cursor:
                self._identity(self.connection, cursor)
            self.connection.autocommit = False
        with _step(self.receipt, "create_work"):
            self.work = self._create_schema("work")
        with _step(self.receipt, "create_candidate"):
            self.candidate = self._create_schema("candidate")
        with _step(self.receipt, "copy"):
            with _write_transaction(self.connection) as cursor:
                _schema_identities(cursor, self.created, self.owner, self.work)
                count = load_silver_rows(self.connection, rows, schema=self.work, table=_WORK_TABLES[0])
                self.receipt["copy_rows"] = count
                if count != len(rows):
                    raise RuntimeError("silver와 COPY 행 수가 다릅니다")
                cursor.execute(sql.SQL("""
                    CREATE TABLE {} (
                        session_key TEXT, session_start_date DATE, first_event_ts TIMESTAMPTZ,
                        last_event_ts TIMESTAMPTZ, last_event_date DATE, status TEXT
                    )
                """).format(sql.Identifier(self.work, _WORK_TABLES[1])))
            self.loaded = True

        profiles = output / "dbt"
        with _step(self.receipt, "dbt_profile"):
            profiles.mkdir(mode=0o700)
            with (profiles / "profiles.yml").open("x", encoding="utf-8") as profile:
                profile.write(_PROFILE)
        for command in ("run", "test"):
            with _step(self.receipt, f"dbt_{command}"):
                _run_dbt(command, self.work, self.candidate, run_id, profiles,
                         self.settings, self.receipt["dbt"])
                if command == "run":
                    self.built = True

        with _step(self.receipt, "candidate_check"), self._read() as cursor:
            _schema_identities(cursor, self.created, self.owner, "")
            relation_oids = _candidate_relations(cursor, self.created[self.candidate], self.owner)
            if _relations(cursor, self.created[self.candidate]).keys() != relation_oids.keys():
                raise RuntimeError("후보에는 승인된 일반 표만 있어야 합니다")
            self.receipt["candidate_relation_oids"] = relation_oids
            self.receipt["candidate_counts"] = {
                table: _table_count(cursor, self.candidate, table) for table in relation_oids
            }
            if self.receipt["candidate_counts"]["fct_events"] != self.receipt["copy_rows"]:
                raise RuntimeError("fct_events와 COPY 행 수가 다릅니다")

    def publish(self, run_id):
        from .pg_first_publish import publish_first_candidate

        try:
            return publish_first_candidate(
                self.connection, candidate_schema=self.candidate,
                created_schemas=self.created, expected_owner=self.owner, run_id=run_id,
            )
        except BaseException as error:
            raise _Hold("publisher", error) from None

    def verify_published(self, run_id, result):
        from psycopg import sql

        from .pg_first_publish import _REGISTRY, _TABLES_BY_ROLE
        from .pg_publish import _ORIGIN_TABLES, _schema_identities

        evidence = self.receipt["published_check"] = {"counts": {}, "owner_verified": False}
        schema_oids = result["target_schema_oids"]
        if schema_oids.keys() != _TABLES_BY_ROLE.keys():
            raise RuntimeError("게시한 스키마 증거가 불완전합니다")
        with self._read() as cursor:
            _schema_identities(cursor, schema_oids, self.owner, "")
            for role, tables in _TABLES_BY_ROLE.items():
                expected = {*tables, _REGISTRY} if role == "ops" else set(tables)
                relations = _relations(cursor, schema_oids[role])
                if role == "ops":
                    # registry의 기본키 인덱스는 데이터 객체와 따로 확인한다.
                    index = relations.pop(f"{_REGISTRY}_pkey", None)
                    if index is None or (index[0], index[2], index[3]) != ("i", self.owner, "p"):
                        raise RuntimeError("registry 기본키 인덱스가 일치하지 않습니다")
                    cursor.execute("""
                        SELECT EXISTS (
                            SELECT 1 FROM pg_catalog.pg_index
                            WHERE indexrelid = %s::oid AND indrelid = %s::oid
                              AND indisprimary AND indisvalid
                        )
                    """, (index[1], result["target_relation_oids"][role][_REGISTRY]))
                    if not cursor.fetchone()[0]:
                        raise RuntimeError("registry 기본키가 게시 registry에 속하지 않습니다")
                if relations.keys() != expected or {
                    name: oid for name, (_, oid, _, _) in relations.items()
                } != result["target_relation_oids"][role] or any(
                    (kind, owner, persistence) != ("r", self.owner, "p")
                    for kind, _, owner, persistence in relations.values()
                ):
                    raise RuntimeError("게시한 표의 이름·OID·소유자가 다릅니다")
                for table in tables:
                    count = _table_count(cursor, role, table, real=table in _ORIGIN_TABLES)
                    evidence["counts"][table] = count
                    if count != self.receipt["candidate_counts"][table]:
                        raise RuntimeError("게시본과 후보의 행 수가 다릅니다")
            cursor.execute(sql.SQL("""
                SELECT schema_name, created_by_run_id = %s, created_at IS NOT NULL FROM ONLY {}
            """).format(sql.Identifier("ops", _REGISTRY)), (run_id,))
            registry = sorted(cursor.fetchall())
            if registry != [(name, True, True) for name in sorted(_TARGETS)]:
                raise RuntimeError("registry의 게시 run 또는 스키마 증거가 다릅니다")
            evidence.update(owner_verified=True, registry_schemas=sorted(_TARGETS), data_origin="real")

    def cleanup(self):
        from psycopg import sql

        from .pg_publish import _creation_oids, _INSERT_ORDER, _schema_identities

        cleanup = self.receipt["cleanup"]
        cleanup["schemas"] = list(self.created)
        if not self.created:
            cleanup["status"] = "nothing_created"
            return

        _creation_oids(tuple(self.created), self.created)
        # 알려진 표만 삭제한다. 관계 잠금 뒤 OID·소유권·이름 집합을 다시 확인한다.
        with _write_transaction(self.connection) as cursor:
            _schema_identities(cursor, self.created, self.owner, "")
            inventory = {}
            for name, oid in self.created.items():
                relations = _relations(cursor, oid)
                allow = set(_WORK_TABLES if name == self.work else _INSERT_ORDER)
                expected = self.loaded if name == self.work else self.built
                if (
                    not relations.keys() <= allow or (expected and relations.keys() != allow)
                    or (name == self.work and not self.loaded and relations)
                    or any((kind, owner, persistence) != ("r", self.owner, "p")
                           for kind, _, owner, persistence in relations.values())
                ):
                    raise RuntimeError("정리할 임시 관계 집합이 일치하지 않습니다")
                inventory[name] = relations
                if relations:
                    tables = sql.SQL(", ").join(
                        sql.SQL("ONLY {}").format(sql.Identifier(name, table))
                        for table in sorted(relations)
                    )
                    cursor.execute(sql.SQL("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE").format(tables))
            _schema_identities(cursor, self.created, self.owner, "")
            cleanup["relations"] = {}
            for name, relations in inventory.items():
                if _relations(cursor, self.created[name]) != relations:
                    raise RuntimeError("잠금 뒤 임시 관계 식별자가 달라졌습니다")
                cleanup["relations"][name] = {table: row[0] for table, row in relations.items()}
                for table in sorted(relations):
                    cursor.execute(sql.SQL("DROP TABLE {} RESTRICT").format(sql.Identifier(name, table)))
                cursor.execute(sql.SQL("DROP SCHEMA {} RESTRICT").format(sql.Identifier(name)))
        cleanup["status"] = "removed"

    def verify_absence(self, *, targets):
        with self._read() as cursor:
            names = [*self.created, *(_TARGETS if targets else ())]
            present = _names(cursor, names)
            self.receipt["absence_check"] = {"read_only": True, "checked": names, "present": present}
            if present:
                raise RuntimeError("정리 또는 롤백 후 부재를 확인할 수 없습니다")

    def close(self):
        if self.connection is not None:
            self.connection.close()


def _table_count(cursor, schema, table, *, real=False):
    from psycopg import sql

    # 게시본에서 real 출처와 행 수를 한 번의 읽기로 검증한다.
    relation = sql.Identifier(schema, table)
    if real:
        cursor.execute(sql.SQL("""
            SELECT count(*), count(*) FILTER (
                WHERE data_origin COLLATE pg_catalog."C" IS DISTINCT FROM 'real'
            )
            FROM ONLY {}
        """).format(relation))
        count, nonreal = cursor.fetchone()
        if nonreal:
            raise RuntimeError("게시본에 real 이외 출처가 있습니다")
        return count
    cursor.execute(sql.SQL("SELECT count(*) FROM ONLY {}").format(relation))
    return cursor.fetchone()[0]


def _dbt_argv(command, work, run_id, profiles):
    from .publish_candidate import _PROJECT, _SELECTOR

    return [
        sys.executable, "-B", "-c", "from dbt.cli.main import cli; cli()", command,
        "--project-dir", str(_PROJECT), "--profiles-dir", str(profiles),
        "--log-path", str(profiles / "logs"), "--target-path", str(profiles / "target"),
        "--target", "fixture", "--no-partial-parse", "--no-write-json", "--log-format", "json",
        "--log-level-file", "none", "--no-use-colors", "--select", *_SELECTOR,
        "--warn-error-options", '{"error": ["NoNodesForSelectionCriteria"]}',
        "--vars", json.dumps({
            "stage2_run_id": run_id, "stage2_source_schema": work,
            "stage2_source_table": _WORK_TABLES[0], "stage2_processed_date": DAY.isoformat(),
            "stage2_range_end_date": DAY.isoformat(),
        }),
    ]


def _secret_forms(environment):
    forms = set()
    for key, value in environment.items():
        if key.startswith("DBT_ENV_SECRET_") and value:
            forms.update((
                value, value.replace('"', '""'), value.replace("'", "''"),
                value.replace("\\", "\\\\").replace("'", "\\'"),
                json.dumps(value, ensure_ascii=False)[1:-1], json.dumps(value)[1:-1],
                quote(value, safe=""), quote_plus(value, safe=""),
            ))
    return sorted((form.encode() for form in forms), key=len, reverse=True)


def _summary(message):
    match = _SUMMARY.fullmatch(message)
    if match is None:
        return None
    return {name.replace("_", "-"): int(value) for name, value in match.groupdict().items()}


def _summary_passed(counters, count):
    return counters == {"PASS": count, "WARN": 0, "ERROR": 0, "SKIP": 0, "NO-OP": 0, "TOTAL": count}


def _dbt_results(stdout, stderr, command):
    from .pg_publish import _INSERT_ORDER

    summaries = []
    nodes = {}
    warnings = 0
    count = 14 if command == "run" else 85
    event_name = "LogModelResult" if command == "run" else "LogTestResult"
    prefix = "model.stage2_v1." if command == "run" else "test.stage2_v1."
    for line in stdout.splitlines() + stderr.splitlines():
        try:
            event = json.loads(line)
        except (ValueError, UnicodeError):
            continue
        if not isinstance(event, dict) or not isinstance(event.get("info"), dict):
            continue
        info, data = event["info"], event.get("data", {})
        warnings += info.get("level") in {"warn", "warning", "error"}
        if info.get("name") == "StatsLine":
            summaries.append(_summary(info["msg"]))
        elif info.get("name") == event_name:
            node = data.get("node_info", {})
            identifier = node.get("unique_id", "")
            # 모델 결과의 status는 PostgreSQL 명령 태그(예: SELECT 1)다.
            status = node.get("node_status") if command == "run" else data.get("status")
            if identifier in nodes:
                warnings += 1
            nodes[identifier] = status

    counters = summaries[-1] if summaries else None
    ids_match = len(nodes) == count and all(identifier.startswith(prefix) for identifier in nodes)
    if command == "run":
        ids_match = ids_match and {
            identifier.removeprefix(prefix) for identifier in nodes
        } == set(_INSERT_ORDER) and all(status == "success" for status in nodes.values())
    else:
        ids_match = ids_match and all(status == "pass" for status in nodes.values())
    return {
        "summary": counters, "completed_nodes": len(nodes), "warning_or_error_events": warnings,
        "expected_nodes": count, "selection_verified": ids_match,
        "passed": len(summaries) == 1 and _summary_passed(counters, count) and ids_match and not warnings,
    }


def _dbt_owned_sessions(environment, since=None, cancel=False):
    # 새 run의 고유 application_name/역할/DB/시각에 해당하는 연결만 관측·취소한다.
    from psycopg import connect
    tag = environment["ELP_STAGE3_DBT_APPLICATION_NAME"]
    if re.fullmatch(r"elp_s3_[0-9a-f]{16}_dbt", tag) is None:
        raise ValueError("dbt 소유 연결 태그가 올바르지 않습니다")
    parameters = {"host": environment["DBT_ENV_SECRET_STAGE2_HOST"],
                  "port": environment["DBT_STAGE2_FIXTURE_PORT"],
                  "dbname": environment["DBT_ENV_SECRET_STAGE2_DB"],
                  "user": environment["DBT_ENV_SECRET_STAGE2_ROLE"],
                  "password": environment["DBT_ENV_SECRET_STAGE2_PASSWORD"],
                  "sslmode": environment["DBT_STAGE2_FIXTURE_SSLMODE"], "connect_timeout": 5}
    with connect(**parameters, options="-c default_transaction_read_only=on -c statement_timeout=5000 -c lock_timeout=1000") as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT pid, backend_start FROM pg_stat_activity WHERE application_name=%s AND usename=current_user AND datname=current_database()", (tag,))
            rows = cursor.fetchall()
            if since is None:
                if rows:
                    raise ValueError("같은 run의 기존 dbt 연결이 있습니다")
                cursor.execute("SELECT clock_timestamp()")
                return cursor.fetchone()[0]
            if any(start < since for _, start in rows):
                raise ValueError("dbt 연결의 시작 시각이 새 실행보다 빠릅니다")
            if cancel:
                for pid, start in rows:
                    cursor.execute("SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE pid=%s AND backend_start=%s AND application_name=%s AND usename=current_user AND datname=current_database()", (pid, start, tag))
                    if cursor.fetchone() not in ((True,), None):
                        raise RuntimeError("소유 dbt 연결의 취소 응답을 확인할 수 없습니다")
            connection.rollback()
            return rows


def _capture_dbt(argv, profiles, env, captured, evidence=None):
    # 정상·수집 오류 모두에서 시작한 자식을 회수하며 강제 종료나 재시도는 하지 않는다.
    evidence = {} if evidence is None else evidence
    bounded = "ELP_STAGE3_DBT_CLIENT_TIMEOUT_SECONDS" in env
    if bounded and env["ELP_STAGE3_DBT_CLIENT_TIMEOUT_SECONDS"] != "1800":
        raise ValueError("고정 dbt client 예산이 아닙니다")
    since = _dbt_owned_sessions(env) if bounded else None
    deadline = monotonic() + 1800 if bounded else None
    child = subprocess.Popen(
        argv, shell=False, cwd=profiles, env=env, stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        start_new_session=bounded,
    )
    capture_error = reap_error = None
    returncode = None
    evidence["child_reaped"] = False
    try:
        evidence["pid"] = child.pid
        with child.stdout, child.stderr, selectors.DefaultSelector() as selector:
            for name, stream in (("stdout", child.stdout), ("stderr", child.stderr)):
                selector.register(stream, selectors.EVENT_READ, name)
            while selector.get_map():
                if bounded and monotonic() >= deadline:
                    raise subprocess.TimeoutExpired(argv, 1800)
                for key, _ in selector.select(timeout=0.2 if bounded else None):
                    data = os.read(key.fd, 65_536)
                    if data:
                        captured[key.data].extend(data)
                    else:
                        selector.unregister(key.fileobj)
    except BaseException as error:
        capture_error = error
        evidence["capture_error_type"] = type(error).__name__
    finally:
        # 유한 경로의 실패는 새 자식 세션에만 정상 취소를 요청한다. 기존 경로는 불변이다.
        if bounded and capture_error is not None:
            try:
                if child.poll() is None:
                    os.killpg(child.pid, signal.SIGINT)
                _dbt_owned_sessions(env, since, cancel=True)
            except BaseException as error:
                evidence["cancel_error_type"] = type(error).__name__
        try:
            returncode = child.wait(timeout=180) if bounded else child.wait()
            evidence["observed_returncode"] = returncode
            if type(returncode) is not int or child.returncode != returncode:
                raise RuntimeError("dbt 자식의 종료 상태를 확인할 수 없습니다")
            evidence["child_reaped"] = True
            if bounded:
                # 종료한 정확 run의 연결이 남으면 게시하지 않고 HOLD한다.
                if _dbt_owned_sessions(env, since):
                    raise _Hold("dbt_sessions", RuntimeError("소유 dbt 연결 부재 미확인"))
                evidence["owned_pg_sessions_absent"] = True
        except BaseException as error:
            reap_error = error
            evidence["reap_error_type"] = type(error).__name__
    # 원 수집 오류를 회수 오류로 덮어쓰지 않는다. 두 오류는 각각 증거에 남는다.
    if capture_error is not None:
        raise capture_error
    if reap_error is not None:
        raise _Hold("dbt_reap", reap_error) from None
    return returncode


def _run_dbt(command, work, candidate, run_id, profiles, settings, evidence):
    environment = {
        "LANG": "C.UTF-8", "TMPDIR": os.environ["TMPDIR"], "PGOPTIONS": _PG_OPTIONS,
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false", "DO_NOT_TRACK": "1",
        "DBT_STAGE2_PROFILE": "stage2_fixture", "DBT_STAGE2_FIXTURE_SCHEMA": candidate,
        "DBT_STAGE2_FIXTURE_PORT": settings["port"], "DBT_STAGE2_FIXTURE_SSLMODE": settings["sslmode"],
        "DBT_ENV_SECRET_STAGE2_HOST": settings["host"], "DBT_ENV_SECRET_STAGE2_DB": settings["dbname"],
        "DBT_ENV_SECRET_STAGE2_ROLE": settings["user"],
        "DBT_ENV_SECRET_STAGE2_PASSWORD": settings["password"],
    }
    secrets = _secret_forms(environment)
    pattern = re.compile(b"|".join(re.escape(secret) for secret in secrets))
    argv = _dbt_argv(command, work, run_id, profiles)
    log_name = f"dbt-{candidate}-{command}.log"
    result = evidence[command] = {"argv": argv, "log": f"dbt/{log_name}", "returncode": None}
    captured = {"stdout": bytearray(), "stderr": bytearray()}
    started = monotonic()
    capture_error = None
    # 시작 전 배타적으로 로그를 확보한다. 중단되면 수집된 바이트와 끝의 비밀 조각을 가린다.
    with (profiles / log_name).open("xb") as log:
        try:
            result["returncode"] = _capture_dbt(argv, profiles, environment, captured, result)
        except BaseException as error:
            capture_error = error
            if not (isinstance(error, _Hold) and error.phase == "dbt_reap"):
                result.setdefault("capture_error_type", type(error).__name__)
        finally:
            result["wall_seconds"] = round(monotonic() - started, 3)
            try:
                for stream, raw in captured.items():
                    data = bytes(raw)
                    if capture_error is not None:
                        partial = max((size for secret in secrets for size in range(1, len(secret))
                                       if data.endswith(secret[:size])), default=0)
                        if partial:
                            data = data[:-partial]
                    output = pattern.sub(b"[REDACTED]", data)
                    if capture_error is not None and partial:
                        output += b"[REDACTED]"
                    log.write(stream.encode("ascii") + b"\n" + output + b"\n")
                log.flush()
                os.fsync(log.fileno())
            except BaseException as log_error:
                if capture_error is not None:
                    result["log_error_type"] = type(log_error).__name__
                raise _Hold("dbt_log", capture_error or log_error) from None
    if capture_error is not None:
        if isinstance(capture_error, _Hold):
            raise capture_error
        raise _Hold("dbt_capture", capture_error) from None

    returncode = result["returncode"]
    uncertain = returncode < 0 or (command == "run" and returncode != 0)
    try:
        result.update(_dbt_results(captured["stdout"], captured["stderr"], command))
        result["passed"] = returncode == 0 and result["passed"]
    except BaseException as error:
        if uncertain:
            raise _Hold("dbt_results", error) from None
        raise
    if uncertain:
        # CTAS 중 연결 오류가 발생하면 개별 dbt COMMIT의 응답을 증명할 수 없다.
        raise _Hold("dbt_exit", subprocess.CalledProcessError(returncode, argv))
    if not result["passed"]:
        raise RuntimeError("고정 dbt 선택과 성공 건수를 확인할 수 없습니다")


@contextmanager
def _step(receipt, name):
    step = {"name": name, "status": "started"}
    receipt["steps"].append(step)
    try:
        yield
    except BaseException as error:
        step.update(_error_details(error))
        step["status"] = "hold" if isinstance(error, _Hold) else "failed"
        raise
    else:
        step["status"] = "ok"


def _error_details(error):
    if isinstance(error, _Hold):
        result = _error_details(error.error)
        result["uncertain_phase"] = error.phase
        if error.rollback_error is not None:
            result["rollback_error_type"] = type(error.rollback_error).__name__
        return result
    result = {"error_type": type(error).__name__}
    sqlstate = getattr(error, "sqlstate", None)
    if isinstance(sqlstate, str) and re.fullmatch(r"[0-9A-Z]{5}", sqlstate):
        result["sqlstate"] = sqlstate
    return result


def _new_receipt(run_id):
    return {
        "run_id": run_id, "processed_date": DAY.isoformat(), "range_end_date": DAY.isoformat(),
        "bronze_run": BRONZE_RUN, "source_file_id": SOURCE_FILE_ID,
        "expected_input_rows": EXPECTED_INPUT_COUNT, "targets": list(_TARGETS),
        "status": "unpublished", "silver": {"status": "not_started"},
        "temporary_schemas": [], "dbt": {}, "steps": [],
        "cleanup": {"status": "not_started"},
    }


def _execute(pg, lake_root, run_id, output, receipt, *, equivalence_prior_run=None):
    preflight_passed = False
    preparation_started = False
    publication_started = False
    try:
        with _step(receipt, "preflight"):
            pg.preflight()
        preflight_passed = True
        with _step(receipt, "silver"):
            receipt["silver"]["status"] = "started"
            result = _publish_silver(
                lake_root, settings=pg.settings, reader_id=run_id, source_file_id=SOURCE_FILE_ID, expected_run_id=BRONZE_RUN,
                run_id=run_id, day=DAY, expected_input_count=EXPECTED_INPUT_COUNT,
                equivalence_prior_run=equivalence_prior_run,
            )
            receipt["silver"].update(status="published", receipt=result["receipt"])
            silver = result["silver"]
            counts = {
                "input": silver.input_count, "silver": silver.silver_count,
                "quarantine": silver.quarantine_count, "retransmission": silver.retransmission_count,
                "quarantine_reasons": dict(silver.quarantine_reason_counts),
            }
            receipt["silver"]["counts"] = counts
            if (counts["input"] != EXPECTED_INPUT_COUNT
                    or counts["input"] != counts["silver"] + counts["quarantine"] + counts["retransmission"]):
                raise RuntimeError("silver의 분류 행 수 합계가 입력과 일치하지 않습니다")
        with _step(receipt, "prepare"):
            preparation_started = True
            pg.prepare(silver.silver_rows, run_id, output)
        with _step(receipt, "publish"):
            publication_started = True
            result = pg.publish(run_id)
            status = result.get("status")
            if status not in {"published", "unpublished", "hold"}:
                raise _Hold("publisher_result", RuntimeError())
            receipt.update(status=status, publication=result)
            for key in ("error_type", "post_commit_error_type"):
                if key in result:
                    receipt[key] = result[key]
        receipt["steps"][-1]["status"] = status
    except BaseException as error:
        receipt.update(_error_details(error))
        if receipt["status"] == "published":
            receipt.setdefault("post_commit_error_type", type(error).__name__)
        elif isinstance(error, _Hold) or publication_started:
            receipt["status"] = "hold"
        if receipt["silver"]["status"] == "started":
            receipt["silver"].update(status="failed", **_error_details(error))
            partial = getattr(error, "receipt", None)
            if partial is not None:
                receipt["silver"]["receipt"] = partial
                if "equivalence" in partial:
                    # 검증된 새 lake 게시와 DW 미착수 HOLD를 서로 다른 사실로 남긴다.
                    receipt["status"] = "hold"
                    if all(row["status"] == "published" and row["verified"]
                           for row in partial["datasets"].values()):
                        receipt["silver"]["status"] = "published"

    if receipt["status"] == "hold":
        receipt["cleanup"]["status"] = "preserved"
        return
    if receipt["status"] == "published":
        try:
            with _step(receipt, "verify_published"):
                pg.verify_published(run_id, receipt["publication"])
        except BaseException as error:
            receipt.setdefault("post_commit_error_type", type(error).__name__)
        if "post_commit_error_type" in receipt:
            receipt["cleanup"]["status"] = "preserved"
            return
        try:
            with _step(receipt, "preserve_publication_evidence"):
                _save_publication_evidence(output, receipt)
        except BaseException as error:
            receipt["post_commit_error_type"] = type(error).__name__
            receipt["cleanup"]["status"] = "preserved"
            return

    if not preflight_passed:
        return
    try:
        if preparation_started:
            with _step(receipt, "cleanup"):
                pg.cleanup()
        else:
            receipt["cleanup"]["status"] = "nothing_created"
    except BaseException as error:
        receipt["cleanup"].update(status="hold" if isinstance(error, _Hold) else "failed",
                                  **_error_details(error))
        if receipt["status"] == "published":
            receipt["post_commit_error_type"] = type(error.error if isinstance(error, _Hold) else error).__name__
        elif isinstance(error, _Hold):
            receipt["status"] = "hold"
        if isinstance(error, _Hold):
            return
    try:
        with _step(receipt, "verify_absence"):
            pg.verify_absence(targets=receipt["status"] == "unpublished")
    except BaseException as error:
        if receipt["status"] == "published":
            receipt.setdefault("post_commit_error_type", type(error).__name__)
        else:
            receipt["absence_error_type"] = type(error).__name__


def _save_publication_evidence(output, receipt):
    # 후처리 receipt 쓰기에 실패하더라도 삭제 전 확인한 게시 증거를 남긴다.
    with (output / "publication-check.json").open("xb") as stream:
        _write_receipt(stream, receipt)
    directory = os.open(output, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def _write_receipt(stream, receipt):
    stream.write((json.dumps(receipt, ensure_ascii=False, indent=2) + "\n").encode())
    stream.flush()
    os.fsync(stream.fileno())


def _validate_lake_root(path):
    root = path.resolve()
    if not path.is_absolute() or root.is_relative_to("/mnt"):
        raise ValueError("lake root는 WSL 내부의 절대 경로여야 합니다")
    # lake 내용을 열지 않고 마운트 정보로 Windows 드라이브의 별칭도 확인한다.
    mounts = {}
    with Path("/proc/self/mountinfo").open(encoding="utf-8") as stream:
        for line in stream:
            mount, _, filesystem = line.partition(" - ")
            mountpoint = re.sub(r"\\([0-7]{3})", lambda match: chr(int(match[1], 8)), mount.split()[4])
            point = Path(mountpoint)
            if root.is_relative_to(point):
                mounts[point] = filesystem.split()[0]
    filesystem = mounts[max(mounts, key=lambda point: len(point.parts))]
    if filesystem in {"9p", "drvfs", "cifs", "smb3", "ntfs", "ntfs3", "fuseblk", "virtiofs"}:
        raise ValueError("lake root가 WSL 내부 파일시스템에 있지 않습니다")
    return root


def main(argv=None):
    parser = argparse.ArgumentParser(description="2019-10-01 Stage 2 실데이터 첫 게시")
    parser.add_argument("--lake-root", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--equivalence-prior-run")
    args = parser.parse_args(argv)
    if _RUN_ID.fullmatch(args.run_id) is None:
        parser.error("run ID는 1~63자의 ASCII 이름이어야 합니다")
    if args.equivalence_prior_run is not None and (
            _RUN_ID.fullmatch(args.equivalence_prior_run) is None
            or args.equivalence_prior_run == args.run_id):
        parser.error("이전 비교 버전은 새 run과 다른 유효 이름이어야 합니다")

    receipt = _new_receipt(args.run_id)
    started = monotonic()
    try:
        lake_root = _validate_lake_root(args.lake_root)
        output = args.output_dir.resolve()
        if output.is_relative_to(lake_root):
            raise ValueError("실행 증거의 경로는 lake 외부여야 합니다")
        output.mkdir(mode=0o700, parents=True, exist_ok=True)
        # 파일을 먼저 확보해 동일 증거 경로에서 재실행하거나 증거를 덮어쓰지 않는다.
        with (output / "receipt.json").open("xb") as stream:
            pg = None
            try:
                with _step(receipt, "settings"):
                    pg = _PgDay(_settings(), receipt)
                _execute(pg, lake_root, args.run_id, output, receipt,
                         equivalence_prior_run=args.equivalence_prior_run)
            except BaseException as error:
                receipt.update(_error_details(error))
            finally:
                if pg is not None:
                    try:
                        pg.close()
                    except BaseException as error:
                        receipt["close_error_type"] = type(error).__name__
                        if receipt["status"] == "published":
                            receipt.setdefault("post_commit_error_type", type(error).__name__)
                receipt["wall_seconds"] = round(monotonic() - started, 3)
                _write_receipt(stream, receipt)
    except BaseException as error:
        print(f"stage2_day_run: {receipt['status']}; {type(error).__name__}", file=sys.stderr)
        return 1
    return 0 if receipt["status"] == "published" and "post_commit_error_type" not in receipt else 1


if __name__ == "__main__":
    sys.exit(main())
