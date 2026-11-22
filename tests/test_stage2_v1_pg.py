"""합성 bronze D부터 PostgreSQL의 fct_events까지 V1 경로를 검증한다."""

import hashlib
import json
import os
import re
import subprocess
import sys
from decimal import Decimal
from pathlib import Path
from threading import Thread
from uuid import uuid4

import pytest

from test_stage2_silver import DAY, SOURCE, bronze_row

_PROJECT = Path(__file__).resolve().parents[1] / "dbt" / "stage2"
_BRONZE_RUN = "synthetic-bronze"
_OWNER_MARK = "elp-stage2-owned"
_PRICE_RAW = "0012.345678901234567890"
_PG_OPTIONS = "-c statement_timeout=5000 -c lock_timeout=2000 -c search_path=pg_catalog"
_SCHEMA_IDENTITY = """
    SELECT oid, pg_get_userbyid(nspowner), obj_description(oid, 'pg_namespace')
    FROM pg_namespace WHERE nspname = %s
"""


def _bronze_snapshot(tmp_path, rows):
    """A 시험과 동일한 형식으로 합성 Parquet와 활성 포인터를 배치한다."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from lake_io import DatasetPolicy, LocalBackend

    backend = LocalBackend(tmp_path / "synthetic", policy=DatasetPolicy("real"))
    partition = f"event_date={DAY}"
    parquet = backend.data / "bronze_real" / partition / f"v={_BRONZE_RUN}" / "part.parquet"
    parquet.parent.mkdir(parents=True)
    stored_rows = [{key: value for key, value in row.items() if key != "data_origin"} for row in rows]
    pq.write_table(pa.Table.from_pylist(stored_rows), parquet)
    payload = parquet.read_bytes()
    identity = {"run_id": _BRONZE_RUN, "source_file_id": SOURCE}
    manifests = backend.data / "_manifests"
    history = manifests / "_bronze_runs"
    active = manifests / "_bronze_active"
    history.mkdir(parents=True)
    active.mkdir()
    (history / f"{_BRONZE_RUN}.json").write_text(json.dumps({
        **identity,
        "outputs": [{
            "dataset": "bronze_real", "partition": partition, "version": _BRONZE_RUN,
            "files": [{
                "path": parquet.name, "bytes": len(payload),
                "sha256": hashlib.sha256(payload).hexdigest(),
            }],
            "rows": len(rows),
        }],
        "bronze_rows": len(rows),
        "quarantine_rows": 0,
        "row_total_verified": True,
        "checks": {
            "source_records": len(rows), "crc_ok": True, "csv_structure_ok": True,
            "header_ok": True, "event_ids_unique": True,
        },
    }), encoding="utf-8")
    (active / f"{SOURCE}.json").write_text(json.dumps(identity), encoding="utf-8")
    return backend


def _redact_dbt_output(output, settings, *, timed_out):
    """연결값의 원문과 인용 형태를 모두 가린 뒤 텍스트로 변환한다."""
    forms = set()
    for key in ("dbname", "user", "password", "host"):
        value = settings[key]
        doubled = value.replace('"', '""')
        for form in (value, doubled, f'"{doubled}"'):
            forms.add(form.encode("utf-8"))
            for ensure_ascii in (True, False):
                forms.add(json.dumps(form, ensure_ascii=ensure_ascii)[1:-1].encode("utf-8"))

    pattern = b"|".join(re.escape(form) for form in sorted(forms, key=len, reverse=True))
    output = re.sub(pattern, b"[REDACTED]", output)
    if timed_out:
        # 캡처가 연결값 도중에 끊겼다면 끝에 남은 조각도 가린다.
        partial = max(
            (length for form in forms for length in range(1, len(form))
             if output.endswith(form[:length])),
            default=0,
        )
        if partial:
            output = output[:-partial] + b"[REDACTED]"
    return output.decode("utf-8", errors="replace")


def test_stage2_v1_pg(tmp_path):
    if os.environ.get("ELP_STAGE2_RUN_PG_FIXTURE") != "1":
        pytest.skip("ELP_STAGE2_RUN_PG_FIXTURE=1 required for the PostgreSQL fixture")

    run_id = uuid4().hex
    schema = f"t2_{run_id}"
    table = f"silver_{run_id}"
    receipt = {
        "schema": {"attempted_name": None, "commit_confirmed": False},
        "dbt": {"run": None, "test": None},
    }
    created_schema = None
    dbt_process = None
    cleanup = "no committed schema recorded"
    cleanup_error = None
    failure = None
    phase = "synthetic bronze and silver checks"
    try:
        import psycopg
        import pyarrow.parquet as pq
        from psycopg import sql
        from psycopg.conninfo import conninfo_to_dict

        from ingest.pg_load import load_silver_rows
        from ingest.silver import prepare_silver_rows, read_bronze_day, write_silver_candidates

        source_rows = [
            bronze_row(1, price=_PRICE_RAW),
            bronze_row(2, price=""),
            bronze_row(3, user_id=""),
        ]
        backend = _bronze_snapshot(tmp_path, source_rows)
        snapshot = read_bronze_day(
            backend, reader_id=run_id, source_file_id=SOURCE, expected_run_id=_BRONZE_RUN, day=DAY,
        )
        assert snapshot.rows == source_rows
        silver = prepare_silver_rows(snapshot.rows, day=DAY, allowed_event_types={"view"})
        candidates = write_silver_candidates(backend, run_id=run_id, day=DAY, result=silver)
        with pq.ParquetFile(candidates["silver_events"]) as parquet:
            staged_rows = parquet.read().to_pylist()
        with pq.ParquetFile(candidates["quarantine_silver"]) as parquet:
            quarantined = parquet.read().to_pylist()
        assert snapshot.input_count == silver.input_count == len(staged_rows) + len(quarantined) == 3
        assert len(staged_rows) == silver.silver_count == 2
        assert len(quarantined) == silver.quarantine_count == 1
        assert quarantined[0]["source_event_id"] == source_rows[2]["source_event_id"]

        expected_prices = [Decimal(_PRICE_RAW), None]
        assert isinstance(staged_rows[0]["price"], Decimal)
        assert [row["price"] for row in staged_rows] == expected_prices
        assert [row["price_raw"] for row in staged_rows] == [_PRICE_RAW, ""]

        phase = "configuration"
        expected_role = os.environ["ELP_STAGE2_PG_EXPECTED_ROLE"]
        settings = conninfo_to_dict(os.environ["ELP_STAGE2_PG_CONNINFO"])
        required = {"host", "dbname", "user", "password"}
        if (
            not all(settings.get(key) for key in required)
            or settings.keys() - required - {"port", "sslmode", "connect_timeout"}
            or "," in settings["host"]
            or settings["user"] != expected_role
            or any(os.environ.get(key) for key in ("PGHOSTADDR", "PGSERVICE"))
        ):
            raise ValueError("Invalid PostgreSQL fixture configuration")
        settings.setdefault("port", "5432")
        settings.setdefault("sslmode", "prefer")
        settings["connect_timeout"] = "5"
        if not 1 <= int(settings["port"]) <= 65535:
            raise ValueError("Invalid PostgreSQL fixture port")

        # 두 클라이언트가 같은 접속 설정을 쓰고 dbt에는 필요한 환경만 넘긴다.
        dbt_env = {
            "LANG": "C.UTF-8",
            "TMPDIR": str(tmp_path),
            "PGOPTIONS": _PG_OPTIONS,
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            "DO_NOT_TRACK": "1",
            "DBT_STAGE2_PROFILE": "stage2_fixture",
            "DBT_STAGE2_FIXTURE_PORT": settings["port"],
            "DBT_STAGE2_FIXTURE_SSLMODE": settings["sslmode"],
            "DBT_STAGE2_FIXTURE_SCHEMA": schema,
            "DBT_ENV_SECRET_STAGE2_HOST": settings["host"],
            "DBT_ENV_SECRET_STAGE2_DB": settings["dbname"],
            "DBT_ENV_SECRET_STAGE2_ROLE": settings["user"],
            "DBT_ENV_SECRET_STAGE2_PASSWORD": settings["password"],
        }
        (tmp_path / "profiles.yml").write_text(
            """stage2_fixture:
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
""",
            encoding="utf-8",
        )
        dbt_args = [
            "--project-dir", str(_PROJECT), "--profiles-dir", str(tmp_path),
            "--log-path", str(tmp_path / "logs"), "--target-path", str(tmp_path / "target"),
            "--target", "fixture", "--no-partial-parse", "--no-write-json",
            "--log-level-file", "none", "--no-use-colors", "--select", "+fct_events",
            "--warn-error-options", '{"error": ["NoNodesForSelectionCriteria"]}',
            "--vars", json.dumps({
                "stage2_run_id": run_id,
                "stage2_source_schema": schema,
                "stage2_source_table": table,
            }),
        ]

        phase = "connect"
        with psycopg.connect(**settings, options=_PG_OPTIONS) as conn:
            try:
                phase = "create fixture schema"
                with conn.transaction():
                    role, database = conn.execute("SELECT current_user, current_database()").fetchone()
                    if role != expected_role or database != settings["dbname"]:
                        raise RuntimeError("Unexpected fixture connection identity")
                    identifier = sql.Identifier(schema)
                    receipt["schema"]["attempted_name"] = schema
                    conn.execute(sql.SQL("CREATE SCHEMA {}").format(identifier))
                    conn.execute(sql.SQL("COMMENT ON SCHEMA {} IS {}").format(
                        identifier, sql.Literal(_OWNER_MARK),
                    ))
                    oid, owner, mark = conn.execute(_SCHEMA_IDENTITY, (schema,)).fetchone()
                    if (owner, mark) != (expected_role, _OWNER_MARK):
                        raise RuntimeError("Unexpected fixture schema identity")
                # 커밋이 끝난 생성만 정리 대상으로 기록한다.
                created_schema = (schema, oid)
                receipt["schema"]["commit_confirmed"] = True
                cleanup = "committed schema recorded; absence unconfirmed"

                phase = "COPY and staging checks"
                original_fields = [field for field in source_rows[0] if field != "price"]
                expected_staging = [
                    (*[row[field] for field in original_fields], row["price"], price, "text", "numeric")
                    for row, price in zip(source_rows[:2], expected_prices, strict=True)
                ]
                with conn.transaction():
                    assert load_silver_rows(conn, staged_rows, schema=schema, table=table) == len(staged_rows)
                    actual_staging = conn.execute(sql.SQL("""
                        SELECT {}, price_raw, price, pg_typeof(price_raw)::text, pg_typeof(price)::text
                        FROM {} ORDER BY source_event_id
                    """).format(
                        sql.SQL(", ").join(map(sql.Identifier, original_fields)),
                        sql.Identifier(schema, table),
                    )).fetchall()
                    assert actual_staging == expected_staging

                # 별도 dbt 프로세스는 커밋된 staging 테이블을 읽는다.
                for command in ("run", "test"):
                    phase = f"dbt {command}"
                    argv = [
                        sys.executable, "-B", "-c", "from dbt.cli.main import cli; cli()",
                        command, *dbt_args,
                    ]
                    dbt_process = subprocess.Popen(
                        argv, cwd=tmp_path, env=dbt_env,
                        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    )
                    timed_out = False
                    try:
                        stdout, stderr = dbt_process.communicate(timeout=30)
                    except subprocess.TimeoutExpired as error:
                        timed_out = True
                        stdout, stderr = error.output or b"", error.stderr or b""
                        # 남은 출력을 메모리에서 비워 자식이 파이프에 막히는 일을 피한다.
                        Thread(target=dbt_process.communicate, daemon=True).start()
                    exit_code = dbt_process.poll()
                    receipt["dbt"][command] = {
                        "exit_code": exit_code, "timed_out": timed_out, "running": exit_code is None,
                    }
                    (tmp_path / f"dbt-{command}.log").write_text(
                        "stdout\n" + _redact_dbt_output(stdout, settings, timed_out=timed_out)
                        + "\nstderr\n" + _redact_dbt_output(stderr, settings, timed_out=timed_out),
                        encoding="utf-8",
                    )
                    if timed_out:
                        raise subprocess.TimeoutExpired(argv, 30)
                    if exit_code:
                        raise subprocess.CalledProcessError(exit_code, argv)

                phase = "fact checks"
                with conn.transaction():
                    facts = conn.execute(sql.SQL("""
                        SELECT source_event_id, data_origin, price_at_event, pg_typeof(price_at_event)::text
                        FROM {} ORDER BY source_event_id
                    """).format(sql.Identifier(schema, "fct_events"))).fetchall()
                assert facts == [
                    (row["source_event_id"], "real", price, "numeric")
                    for row, price in zip(source_rows[:2], expected_prices, strict=True)
                ]
                receipt["checks"] = {
                    "source_rows": snapshot.input_count,
                    "silver_rows": len(staged_rows),
                    "quarantine_rows": len(quarantined),
                    "staging_rows": len(actual_staging),
                    "fact_rows": len(facts),
                    "distinct_fact_source_event_ids": len({row[0] for row in facts}),
                    "real_verified": True,
                    "price_types_verified": True,
                    "null_price_verified": True,
                }
            finally:
                if created_schema is not None:
                    created_name, created_oid = created_schema
                    try:
                        with conn.transaction():
                            identity = conn.execute(_SCHEMA_IDENTITY, (created_name,)).fetchone()
                            if identity != (created_oid, expected_role, _OWNER_MARK):
                                cleanup = "schema identity unconfirmed; DROP withheld"
                                raise RuntimeError("Fixture cleanup identity mismatch")
                            # 시간 초과로 dbt가 아직 실행 중이면 해당 스키마를 보존한다.
                            if dbt_process is not None and dbt_process.poll() is None:
                                cleanup = "schema identity confirmed; dbt still running; DROP withheld"
                                raise RuntimeError("Fixture dbt process is still active")
                            cleanup = "schema identity confirmed; DROP unconfirmed"
                            # 예정된 관계만 의존 순서로 지우고 다른 객체가 있으면 멈춘다.
                            for relation in (
                                "fct_events",
                                "dim_product_attr_combo",
                                "dim_product",
                                "dim_category",
                                "dim_user",
                                "dim_time",
                                "dim_date",
                                table,
                            ):
                                conn.execute(sql.SQL("DROP TABLE IF EXISTS {} RESTRICT").format(
                                    sql.Identifier(created_name, relation),
                                ))
                            conn.execute(sql.SQL("DROP SCHEMA {} RESTRICT").format(
                                sql.Identifier(created_name),
                            ))
                        cleanup = "DROP committed; absence unconfirmed"
                        with conn.transaction():
                            if conn.execute(_SCHEMA_IDENTITY, (created_name,)).fetchone() is not None:
                                raise RuntimeError("Fixture schema still present after DROP")
                        cleanup = "recorded schema absent after DROP"
                    except Exception as error:
                        cleanup_error = type(error).__name__
    except Exception as error:
        failure = f"{phase}: {type(error).__name__}"

    finally:
        dbt_status = receipt["dbt"].get(phase.removeprefix("dbt "))
        if dbt_status is not None and dbt_status["timed_out"]:
            dbt_status["exit_code"] = dbt_process.poll()
            dbt_status["running"] = dbt_status["exit_code"] is None
        receipt["cleanup"] = cleanup
        try:
            (tmp_path / "fixture-receipt.json").write_text(
                json.dumps(receipt, indent=2) + "\n", encoding="utf-8",
            )
        except OSError as error:
            receipt_error = type(error).__name__
        else:
            receipt_error = None

    if failure or cleanup_error or receipt_error:
        status = ""
        if dbt_status is not None:
            status = (
                f" [exit_code={dbt_status['exit_code']}, "
                f"timed_out={dbt_status['timed_out']}, running={dbt_status['running']}]"
            )
        attempted_name = receipt["schema"]["attempted_name"]
        scope = f" for {attempted_name}" if attempted_name is not None else ""
        pytest.fail(
            f"V1 PostgreSQL fixture ({failure or 'checks completed'}{status}). Cleanup{scope}: {cleanup}"
            + (f" ({cleanup_error})" if cleanup_error else "")
            + (f". Receipt write: {receipt_error}" if receipt_error else ""),
            pytrace=False,
        )
