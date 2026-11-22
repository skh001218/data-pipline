"""기존 Stage 2 모델로 범위 후보를 만들고 합성 게시본을 검사한다."""

from collections.abc import Mapping
import json
from pathlib import Path
import re
import subprocess
import sys
from typing import TYPE_CHECKING
from urllib.parse import quote, quote_plus

from psycopg import ClientCursor, Connection, sql
from psycopg.pq import PipelineStatus, TransactionStatus
from psycopg.rows import tuple_row

from .pg_publish import (
    _creation_oids, _DATE, _DATE_TABLES, _INSERT_ORDER, _key_match, _schema_identities,
)

if TYPE_CHECKING:
    from .publish_scope import PreparedPublishScope


_PROJECT = Path(__file__).resolve().parents[2] / "dbt" / "stage2"
_SELECTOR = (
    "+mart_daily_kpi", "+mart_funnel_reach", "+mart_funnel_ordered",
    "+session_index", "+fct_order_items",
)


def _dbt(command, scope, schema, run_id, profiles_dir, dbt_env):
    """호출자가 제공하는 fixture 프로필로 고정 dbt 노드를 한 번 실행한다."""
    argv = [
        sys.executable, "-B", "-c", "from dbt.cli.main import cli; cli()", command,
        "--project-dir", str(_PROJECT), "--profiles-dir", str(profiles_dir),
        "--log-path", str(profiles_dir / "logs"), "--target-path", str(profiles_dir / "target"),
        "--target", "fixture", "--no-partial-parse", "--no-write-json",
        "--log-level-file", "none", "--no-use-colors", "--select", *_SELECTOR,
        "--warn-error-options", '{"error": ["NoNodesForSelectionCriteria"]}',
        "--vars", json.dumps({
            "stage2_run_id": run_id,
            "stage2_source_schema": scope.work_schema,
            "stage2_source_table": scope.context_table,
            "stage2_processed_date": scope.processed_date.isoformat(),
            "stage2_range_end_date": scope.range_end_date.isoformat(),
        }),
    ]
    forms = set()
    for name, value in dbt_env.items():
        if name.startswith("DBT_ENV_SECRET_") and value:
            forms.update((
                value, value.replace('"', '""'),
                value.replace("\\", "\\\\").replace("'", "\\'"),
                json.dumps(value, ensure_ascii=False)[1:-1], json.dumps(value)[1:-1],
                quote(value, safe=""), quote_plus(value, safe=""),
            ))
    secrets = sorted((form.encode("utf-8") for form in forms), key=len, reverse=True)
    pattern = re.compile(b"|".join(re.escape(secret) for secret in secrets)) if secrets else None

    # 실행 전에 새 파일을 확보해 기존 증거를 덮어쓰거나 같은 대상으로 다시 실행하지 않는다.
    try:
        with (profiles_dir / f"dbt-{schema}-{command}.log").open("xb") as log:
            timed_out = False
            try:
                result = subprocess.run(
                    argv, shell=False, cwd=profiles_dir,
                    env={**dbt_env, "DBT_STAGE2_FIXTURE_SCHEMA": schema},
                    stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    timeout=30, check=False,
                )
            except (OSError, subprocess.TimeoutExpired) as error:
                timed_out = isinstance(error, subprocess.TimeoutExpired)
                status = type(error).__name__
                stdout = error.output if timed_out else b""
                stderr = error.stderr if timed_out else b""
                failed = True
            else:
                status = f"exit={result.returncode}"
                stdout, stderr = result.stdout, result.stderr
                failed = result.returncode != 0

            log.write(f"status {status}\n".encode("ascii"))
            for stream, data in ((b"stdout", stdout), (b"stderr", stderr)):
                output = data or b""
                if pattern is not None:
                    output = pattern.sub(b"[REDACTED]", output)
                if timed_out:
                    # 시간 초과로 비밀값 중간에서 캡처가 끊긴 경우 끝의 조각도 가린다.
                    partial = max(
                        (size for secret in secrets for size in range(1, len(secret))
                         if output.endswith(secret[:size])),
                        default=0,
                    )
                    if partial:
                        output = output[:-partial] + b"[REDACTED]"
                log.write(stream + b"\n" + output + b"\n")
    except OSError as error:
        raise RuntimeError(f"dbt {command} 로그 보존 실패 ({type(error).__name__})") from None
    if failed:
        raise RuntimeError(f"dbt {command} 실행 실패 ({status})")


def _prepare_relations(cursor, scope, target_schema, candidate_schema, composite_schema):
    """교체할 모델 행과 게시 후 읽힐 전체 모델 뷰를 생성한다."""
    work_keys = sql.Identifier(scope.work_schema, scope.replace_keys_table)
    keys = sql.Identifier(candidate_schema, "replace_keys")
    # 이미 게시된 조합은 A가 담고, 신규 조합은 모델이 계산한 키를 그대로 가져온다.
    cursor.execute(sql.SQL("""
        INSERT INTO {} (table_name, key)
        SELECT DISTINCT 'dim_product_attr_combo', c.attr_combo_sk
        FROM {} AS c
        JOIN {} AS p ON c.product_id COLLATE pg_catalog."C" = p.product_id
        ON CONFLICT (table_name, key) DO NOTHING
    """).format(
        work_keys, sql.Identifier(scope.work_schema, "dim_product_attr_combo"),
        sql.Identifier(scope.work_schema, scope.affected_products_table),
    ))
    cursor.execute(sql.SQL("""
        CREATE TABLE {} (
            table_name TEXT COLLATE pg_catalog."C",
            key TEXT COLLATE pg_catalog."C",
            PRIMARY KEY (table_name, key)
        )
    """).format(keys))
    cursor.execute(sql.SQL("INSERT INTO {} SELECT table_name, key FROM {}").format(keys, work_keys))

    # 날짜는 게시 커널과 동일하게 ISO 텍스트로, 나머지 키는 원문으로 비교한다.
    for table in _INSERT_ORDER:
        work = sql.Identifier(scope.work_schema, table)
        candidate = sql.Identifier(candidate_schema, table)
        composite = sql.Identifier(composite_schema, table)
        if table == "dim_time":
            cursor.execute(sql.SQL("CREATE TABLE {} AS SELECT * FROM {}").format(candidate, work))
            cursor.execute(sql.SQL("CREATE VIEW {} AS SELECT * FROM {}").format(composite, candidate))
            continue

        match = _key_match(keys, table, _DATE if table in _DATE_TABLES else None)
        cursor.execute(sql.SQL("CREATE TABLE {} AS SELECT r.* FROM {} AS r WHERE {}").format(
            candidate, work, match,
        ), (table,))
        if table == "mart_daily_kpi":
            # 세션이 모두 사라진 귀속일은 모델 날짜 목록에서 빠져도 두 범위 행을 유지한다.
            cursor.execute(sql.SQL("""
                INSERT INTO {} (
                    session_start_date, session_scope, active_users, sessions, view_sessions,
                    cart_sessions, purchase_sessions, orders, approx_revenue,
                    purchase_session_rate_numerator, purchase_session_rate_denominator,
                    purchase_session_rate, metrics_rule_version, data_origin
                )
                SELECT d.date, s.session_scope, 0, 0, 0, 0, 0, 0, NULL, 0, 0, NULL, 'v1', 'real'
                FROM {} AS d
                CROSS JOIN (VALUES ('final'), ('all_states')) AS s(session_scope)
                WHERE NOT EXISTS (
                    SELECT 1 FROM {} AS m WHERE m.session_start_date = d.date
                )
            """).format(candidate, sql.Identifier(scope.work_schema, scope.affected_dates_table), candidate))
        # 양쪽의 같은 이름을 같은 순서로 읽어 열 순서 차이가 합성에 영향을 주지 않게 한다.
        cursor.execute(sql.SQL("SELECT * FROM {} LIMIT 0").format(candidate))
        fields = sql.SQL(", ").join(sql.Identifier(column.name) for column in cursor.description)
        cursor.execute(sql.SQL("""
            CREATE VIEW {} AS
            SELECT {} FROM {} AS r WHERE NOT {}
            UNION ALL SELECT {} FROM {}
        """).format(
            composite, fields, sql.Identifier(target_schema, table), match, fields, candidate,
        ), (table,))


def build_publish_candidate(
    connection: Connection,
    scope: "PreparedPublishScope",
    *,
    target_schema: str,
    candidate_schema: str,
    composite_schema: str,
    created_schemas: Mapping[str, int],
    run_id: str,
    profiles_dir: Path,
    dbt_env: Mapping[str, str],
) -> None:
    """기존 fixture 프로필을 사용해 work 모델을 만들고 전체 합성 검사를 마친다.

    호출자는 준비한 scope와 각 스키마의 CREATE를 커밋하고 유휴 연결을 전달한다.
    프로필의 fixture target은 DBT_STAGE2_FIXTURE_SCHEMA를 사용한다. 호출자가
    성공 반환을 확인한 뒤 빈 previous 스키마를 원자 게시 커널에 직접 넘긴다.
    """
    if (
        connection.info.transaction_status != TransactionStatus.IDLE
        or connection.info.pipeline_status != PipelineStatus.OFF
    ):
        raise ValueError("후보 빌드에는 커밋된 scope와 유휴 연결이 필요합니다")
    schemas = (target_schema, scope.work_schema, candidate_schema, composite_schema)
    oids = _creation_oids(schemas, created_schemas)
    owner = connection.info.user
    profiles_dir = Path(profiles_dir).resolve()

    with connection.transaction(), connection.cursor(row_factory=tuple_row) as cursor:
        _schema_identities(cursor, oids, owner, scope.work_schema)
    _dbt("run", scope, scope.work_schema, run_id, profiles_dir, dbt_env)

    # 뷰 정의에 모델 이름 리터럴이 남도록 psycopg의 클라이언트 바인딩을 사용한다.
    with connection.transaction(), ClientCursor(connection, row_factory=tuple_row) as cursor:
        _schema_identities(cursor, oids, owner, candidate_schema)
        _prepare_relations(cursor, scope, target_schema, candidate_schema, composite_schema)
    _dbt("test", scope, composite_schema, run_id, profiles_dir, dbt_env)
