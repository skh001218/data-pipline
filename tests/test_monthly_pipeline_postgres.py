"""합성 월분할과 CLI를 기존 실제 PostgreSQL 잠금으로 연결한다."""
import json
import os
import subprocess
import sys

import pytest

from ingest.pipeline import run_monthly_pipeline
from lake_io import ActivationState, reading_bronze_snapshot
from test_monthly_pipeline import CODE_VERSION, LIMITS, ROWS, backend, csv_bytes, store


@pytest.mark.parametrize("kind", ["zip", "gzip", "zip64"])
def test_monthly_pipeline_uses_real_postgres(backend, tmp_path, pg_conninfo, kind):
    # local_lock_doubles를 요청하지 않으므로 실제 PG 세션 잠금을 사용한다.
    raw, digest = store(backend, tmp_path, kind, csv_bytes(ROWS))
    result = run_monthly_pipeline(
        backend, raw.name, digest, "real-pg-month", conninfo=pg_conninfo,
        code_version=CODE_VERSION, **LIMITS,
    )
    assert result.state is ActivationState.CONFIRMED
    assert not result.diagnostics
    with reading_bronze_snapshot(backend, "pg-reader", digest) as snapshot:
        assert snapshot.run == result.run
        assert (snapshot.run.bronze_rows, snapshot.run.quarantine_rows) == (3, 3)
        assert snapshot.run.checks.source_records == len(ROWS)
        assert len(snapshot.run.outputs) == 3
        assert all(path.is_file() for files in snapshot.files for path in files)


def test_empty_monthly_pipeline_uses_real_postgres(backend, tmp_path, pg_conninfo):
    raw, digest = store(backend, tmp_path, "zip", csv_bytes([]))
    result = run_monthly_pipeline(
        backend, raw.name, digest, "real-pg-empty", conninfo=pg_conninfo,
        code_version=CODE_VERSION, **LIMITS,
    )
    assert result.state is ActivationState.CONFIRMED
    with reading_bronze_snapshot(backend, "empty-reader", digest) as snapshot:
        assert snapshot.run.checks.source_records == 0
        assert snapshot.run.outputs == snapshot.files == ()


def test_cli_uses_real_postgres_without_logging_conninfo(backend, tmp_path, pg_conninfo):
    raw, digest = store(backend, tmp_path, "gzip", csv_bytes(ROWS))
    # 실제 연결 값은 환경에만 전달하며 명령줄과 진단 출력에는 넣지 않는다.
    name = "MONTHLY_PIPELINE_TEST_CONNINFO"
    env = {**os.environ, name: pg_conninfo}
    args = [sys.executable, "-m", "ingest", "--lake-root", str(backend.root),
            "--raw-name", raw.name, "--expected-sha256", digest,
            "--run-id", "real-pg-cli", "--code-version", CODE_VERSION, "--conninfo-env", name]
    for key, value in LIMITS.items():
        args.extend(["--" + key.replace("_", "-"), str(value)])
    result = subprocess.run(args, env=env, capture_output=True, text=True, timeout=45)
    # 실패 단언에도 비밀 문자열 자체가 pytest에 노출되지 않도록 bool만 검사한다.
    credential_exposed = pg_conninfo in result.stdout + result.stderr
    assert not credential_exposed
    assert result.returncode == 0
    assert result.stderr == ""
    value = json.loads(result.stdout)
    assert value == {"state": "confirmed", "run_id": "real-pg-cli", "bronze_rows": 3, "quarantine_rows": 3}
    claim_path = backend.data / "_manifests" / "_claims" / "real-pg-cli.json"
    claim = json.loads(claim_path.read_text())
    assert claim["code_version"] == CODE_VERSION
    token_exposed = claim["claim_token"] in result.stdout + result.stderr
    assert not token_exposed
    with reading_bronze_snapshot(backend, "cli-reader", digest) as snapshot:
        assert snapshot.run.run_id == value["run_id"]
