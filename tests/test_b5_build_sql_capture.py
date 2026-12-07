"""Build SQL proof from dbt and read it through a disposable PostgreSQL fixture."""

from datetime import date
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
from uuid import uuid4

import psycopg
from psycopg import sql
import pytest

pytest.importorskip("pyiceberg")

from generalization import b5_convergence as convergence
from generalization.b5_batch_backend import _digest, _json
from generalization.b5_batch_ctl import (
    CTL_DDL, DAG, SOURCE, TABLE, CtlRefresh, CtlStore, CtlTransaction, read_published_build_sql,
)
from generalization.b5_batch_runtime import CONFIG_FILE, CONFIG_SHA256, DATABASE, IMAGE, WRITER, PrivatePostgres
from generalization.b5_batch_store import POSTGRES_STAGE_DDL, PostgresStore
from generalization.b5_data_model import SILVER_DDL
from db_explorer.mart_catalog import BatchMartCatalog


DAY_1, DAY_2 = "2026-12-01", "2026-12-02"
FIRST_EVENTS = [["a", f"{DAY_1}T01:00:00Z", 3], ["b", f"{DAY_2}T02:00:00Z", 7]]
SECOND_EVENTS = FIRST_EVENTS + [["c", f"{DAY_2}T03:00:00Z", 11]]


def _dbt_artifact(target, query, invocation, *, status="success", executed=None):
    path = target / "compiled" / convergence._MODEL_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(query)
    (target / "run_results.json").write_text(json.dumps({
        "results": [{"unique_id": "model.b5_data_path.daily_event_totals", "status": status,
                     "compiled": True, "compiled_code": query.decode("utf-8")}],
        "metadata": {"dbt_version": "1.11.17", "invocation_id": invocation},
    }))
    if executed is not None:
        path = target / "run" / convergence._MODEL_PATH
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(executed)


def test_exact_bytes_must_appear_in_successful_run_and_independent_compile(tmp_path):
    query = "\r\n select 'é'\r\n\n".encode("utf-8")
    executed = b"create table daily_test as " + query
    run, compile_target = tmp_path / "run", tmp_path / "compile"
    _dbt_artifact(run, query, "run", executed=executed)
    _dbt_artifact(compile_target, query, "compile")
    evidence = convergence._capture_dbt_sql(run, compile_target, "test", 10, "project")
    assert evidence["sql"].encode("utf-8") == query
    assert evidence["sql_sha256"] == evidence["recompiled_sql_sha256"] == sha256(query).hexdigest()

    _dbt_artifact(compile_target, query.replace(b"\r\n", b"\n"), "compile")
    with pytest.raises(ValueError, match="independent dbt compilation differs"):
        convergence._capture_dbt_sql(run, compile_target, "test", 10, "project")
    _dbt_artifact(run, query, "run", executed=executed, status="error")
    with pytest.raises(ValueError, match="lacks a successful compiled model result"):
        convergence._capture_dbt_sql(run, compile_target, "test", 10, "project")
    _dbt_artifact(run, query, "run", executed=b"create table daily_test as select 1")
    _dbt_artifact(compile_target, query, "compile")
    with pytest.raises(ValueError, match="absent from the executed dbt statement"):
        convergence._capture_dbt_sql(run, compile_target, "test", 10, "project")


@pytest.fixture
def isolated_postgres(tmp_path, monkeypatch):
    pytest.importorskip("dbt.cli.main")
    if shutil.which("docker") is None or subprocess.run(
        ["docker", "image", "inspect", IMAGE], capture_output=True, timeout=15,
    ).returncode:
        pytest.skip("The disposable fixture requires the locally cached B5 PostgreSQL image")
    root = tmp_path.resolve()
    root.chmod(0o700)
    for name in ("s", "work"):
        (root / name).mkdir(mode=0o700)
    name = f"b5-build-sql-{uuid4().hex}"
    subprocess.run([
        "docker", "run", "--detach", "--pull=never", "--name", name, "--network", "none",
        "--user", f"{os.getuid()}:{os.getgid()}", "-e", "POSTGRES_PASSWORD=discard-after-test",
        "-e", f"POSTGRES_DB={DATABASE}", "-e", "PGDATA=/tmp/b5-pgdata",
        "--mount", f"type=bind,source={root / 's'},target=/var/run/postgresql",
        IMAGE, "-c", "listen_addresses=", "-c", "unix_socket_directories=/var/run/postgresql",
        "-c", "unix_socket_permissions=0700",
    ], check=True, capture_output=True, timeout=30)
    socket_fd = os.open(root / "s", os.O_RDONLY | os.O_DIRECTORY)
    try:
        address = {"host": f"/proc/self/fd/{socket_fd}", "dbname": DATABASE,
                   "autocommit": True, "connect_timeout": 1}
        deadline = time.monotonic() + 20
        while True:
            logs = subprocess.run(["docker", "logs", name], capture_output=True, text=True, timeout=10)
            if "PostgreSQL init process complete" in logs.stdout:
                try:
                    admin = psycopg.connect(**address, user="postgres")
                    break
                except psycopg.OperationalError:
                    pass
            if time.monotonic() >= deadline:
                pytest.fail(logs.stdout + logs.stderr)
            time.sleep(0.2)
        with admin:
            (root / "s").chmod(0o700)
            system_id, = admin.execute("SELECT system_identifier::text FROM pg_control_system()").fetchone()
            identity = [(root / part).stat() for part in ("s", "s/.s.PGSQL.5432")]
            owner = root / "owner.json"
            owner.write_text(json.dumps({
                "root": str(root), "image": IMAGE, "network": "none", "published_ports": [],
                "socket_port": 5432, "system_identifier": system_id,
                "socket_directory": [identity[0].st_dev, identity[0].st_ino],
                "socket": [identity[1].st_dev, identity[1].st_ino],
            }))
            owner.chmod(0o600)
            admin.execute("""
                CREATE ROLE b5_stage_writer LOGIN;
                CREATE ROLE b5_dbt_candidate LOGIN;
                CREATE ROLE b5_evidence_reader LOGIN;
                CREATE SCHEMA b5_fixture;
            """ + POSTGRES_STAGE_DDL + SILVER_DDL + convergence.DATA_HEAD_DDL + CTL_DDL)
            admin.execute("""
                CREATE TABLE b5_fixture.gold (
                    event_day date PRIMARY KEY, event_count bigint, amount_minor_sum bigint);
                CREATE TABLE b5_fixture.applied (event_id text PRIMARY KEY);
                GRANT EXECUTE ON FUNCTION pg_control_system() TO b5_dbt_candidate, b5_stage_writer;
                GRANT USAGE ON SCHEMA b5_fixture, silver TO b5_stage_writer;
                GRANT SELECT, INSERT ON b5_fixture.refresh_stage, b5_fixture.applied TO b5_stage_writer;
                GRANT SELECT, UPDATE ON b5_fixture.refresh_head, b5_fixture.data_head TO b5_stage_writer;
                GRANT UPDATE ON b5_fixture.applied TO b5_stage_writer;
                GRANT SELECT, INSERT, DELETE ON b5_fixture.gold TO b5_stage_writer;
                GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA silver TO b5_stage_writer;
                CREATE SCHEMA t2_b5_data_convergence AUTHORIZATION b5_dbt_candidate;
                GRANT USAGE ON SCHEMA silver TO b5_dbt_candidate;
                GRANT SELECT ON ALL TABLES IN SCHEMA silver TO b5_dbt_candidate;
                GRANT USAGE ON SCHEMA t2_b5_data_convergence TO b5_stage_writer;
                ALTER DEFAULT PRIVILEGES FOR ROLE b5_dbt_candidate IN SCHEMA t2_b5_data_convergence
                    GRANT SELECT ON TABLES TO b5_stage_writer;
                GRANT USAGE ON SCHEMA ctl, b5_fixture TO b5_evidence_reader;
                GRANT SELECT ON ctl.source_registry, ctl.mart_registry, ctl.capture_run, ctl.refresh_run,
                    b5_fixture.refresh_stage, b5_fixture.refresh_head TO b5_evidence_reader;
            """)
            monkeypatch.setenv("ELP_B5_DBT_PYTHON", sys.executable)
            with psycopg.connect(**address, user="b5_evidence_reader") as reader:
                yield PrivatePostgres(root), admin, reader
    finally:
        os.close(socket_fd)
        subprocess.run(["docker", "rm", "--force", "--volumes", name], check=True, capture_output=True, timeout=15)


def _runtime(endpoint):
    store = CtlStore(PostgresStore(lambda: endpoint.connect(WRITER, verify_system=True)),
                     endpoint.owner["system_identifier"], "source-config", "test")
    return CtlRefresh(store=store, capture=None, config=json.loads(CONFIG_FILE.read_bytes()),
                      config_sha256=CONFIG_SHA256, revision="test", postgres=endpoint,
                      retail={}, work=endpoint.root / "work")


def _seed_silver(runtime, name, snapshot, events, previous=None):
    context = {"dag_id": DAG, "run_id": name, "start": None, "end": None, "input_version": runtime.input_version}
    run_id = _digest(context)[:40]
    head = ["app", snapshot]
    new_events = events if previous is None else events[len(previous[2]):]
    days = sorted({stamp[:10] for _, stamp, _ in new_events})
    rows = [{"created_at": event[1]} for event in events]
    stages = {
        "extract": {"base": ["app", None] if previous is None else previous[1],
                    "baseline": [] if previous is None else previous[2]},
        "commit_bronze": {"head": head, "rows": rows},
        "refresh_silver": {"silver_run": run_id, "bronze": head, "events": events,
                           "retail_bronze": ["retail", 1], "dbt_days": days},
    }
    with runtime.store.transaction() as tx:
        tx.connection.execute("""
            INSERT INTO silver.b5_data_path_runs VALUES (%s, %s, '[]', '[]', %s, 'retail')
        """, (run_id, previous[0] if previous else None, CONFIG_SHA256))
        with tx.connection.cursor() as cursor:
            cursor.executemany("""
                INSERT INTO silver.events_common VALUES (%s, %s, %s, %s, %s, %s, 'replay')
            """, [(run_id, SOURCE, TABLE, *event) for event in events])
        ref = None
        for stage, payload in stages.items():
            record = {"context": context, "stage": stage, "parent": ref, "payload": payload}
            ref = _digest(record)
            tx.save(DAG, name, stage, ref, _json(record))
    return (run_id, head, rows), _invoke(runtime, name, "compute_impact", {"ref": ref})


def _invoke(runtime, name, stage, previous):
    return runtime.run_stage(stage, dag_id=DAG, run_id=name, data_interval_start=None,
                             data_interval_end=None, previous=previous)


@pytest.mark.docker
def test_actual_dbt_capture_failed_and_resumed_publications(isolated_postgres, monkeypatch):
    endpoint, admin, reader = isolated_postgres
    runtime = _runtime(endpoint)
    binding = runtime.store.binding
    actual = {}
    real_run = subprocess.run

    def observe_dbt(command, **kwargs):
        result = real_run(command, **kwargs)
        if "--target-path" in command:
            index = command.index("--target-path")
            target = Path(command[index + 1])
            run_id = json.loads(command[command.index("--vars") + 1])["b5_silver_run"]
            actual[run_id, command[index - 1]] = (target / "compiled" / convergence._MODEL_PATH).read_bytes()
        return result

    monkeypatch.setattr(convergence.subprocess, "run", observe_dbt)
    first, impact = _seed_silver(runtime, "first", 1, FIRST_EVENTS)
    gold = _invoke(runtime, "first", "refresh_gold", impact)
    quality = _invoke(runtime, "first", "check_quality", gold)
    assert quality["passed"] is True
    assert read_published_build_sql(reader, binding) is None
    _invoke(runtime, "first", "publish", quality)
    first_proof = read_published_build_sql(reader, binding, published_version=gold["ref"])
    assert first_proof["incremental_sql"] == actual[first[0], "run"] == actual[first[0], "compile"]
    assert first_proof["affected_days"] == [DAY_1, DAY_2]

    second, impact = _seed_silver(runtime, "second", 2, SECOND_EVENTS, first)
    admin.execute("REVOKE SELECT ON silver.events_common FROM b5_dbt_candidate")
    with pytest.raises(subprocess.CalledProcessError) as failure:
        _invoke(runtime, "second", "refresh_gold", impact)
    assert "run" in failure.value.cmd
    admin.execute("GRANT SELECT ON silver.events_common TO b5_dbt_candidate")
    assert not list(runtime.work.glob(f"*{second[0]}*"))
    assert read_published_build_sql(reader, binding) == first_proof

    def fail_gold_save(self, dag, name, stage, ref, body):
        save(self, dag, name, stage, ref, body)
        if stage == "refresh_gold":
            raise RuntimeError("injected refresh_gold rollback")

    save = CtlTransaction.save
    with monkeypatch.context() as failure_scope:
        failure_scope.setattr(CtlTransaction, "save", fail_gold_save)
        with pytest.raises(RuntimeError, match="refresh_gold rollback"):
            _invoke(runtime, "second", "refresh_gold", impact)
    with runtime.store.transaction() as tx:
        assert tx.load(DAG, "second", "refresh_gold") is None

    def forbid_rebuild(*args, **kwargs):
        pytest.fail("A resumed stage attempted to rebuild the candidate")

    with monkeypatch.context() as reuse:
        reuse.setattr(convergence.subprocess, "run", forbid_rebuild)
        runtime = _runtime(endpoint)
        gold = _invoke(runtime, "second", "refresh_gold", impact)
        quality = _invoke(runtime, "second", "check_quality", gold)
    assert quality["passed"] is True
    with runtime.store.transaction() as tx:
        ref, body = tx.load(DAG, "second", "refresh_gold")
    evidence = json.loads(body)["payload"]["build_sql"]
    assert ref == _digest(json.loads(body)) == gold["ref"]
    assert evidence["dbt_project_sha256"] == convergence.dbt_project_sha256()
    assert evidence["dbt_invocation_id"] != evidence["dbt_compile_invocation_id"]

    def fail_publish(tx):
        assert read_published_build_sql(tx.connection, binding)["published_version"] == gold["ref"]
        assert read_published_build_sql(reader, binding) == first_proof
        raise RuntimeError("injected publish rollback")

    runtime.before_publish_commit = fail_publish
    with pytest.raises(RuntimeError, match="publish rollback"):
        _invoke(runtime, "second", "publish", quality)
    assert read_published_build_sql(reader, binding) == first_proof
    runtime.before_publish_commit = None
    publish = _invoke(runtime, "second", "publish", quality)
    proof = read_published_build_sql(reader, binding, published_version=gold["ref"])
    assert proof["publish_ref"] == publish["ref"]
    publish_body, = admin.execute("SELECT body FROM b5_fixture.refresh_stage WHERE ref = %s",
                                  (publish["ref"],)).fetchone()
    assert json.loads(publish_body)["payload"]["build_sql_sha256"] == _digest(evidence)
    assert proof["incremental_sql"] == actual[second[0], "run"] == actual[second[0], "compile"]
    assert evidence["sql"].encode("utf-8") == proof["incremental_sql"]
    assert second[0].encode() in proof["incremental_sql"] and proof["full_sql"] is None
    assert proof["affected_days"] == proof["dbt_days"] == [DAY_2]
    catalog = BatchMartCatalog(reader)
    surfaced = catalog.build_sql(binding, "daily_event_totals")
    assert "full" in surfaced, surfaced
    assert surfaced["full"]["reason"] == "full_sql_not_recorded"
    assert surfaced["incremental"]["sql"].encode() == actual[second[0], "run"]
    assert surfaced["incremental"]["sql_sha256"] == sha256(actual[second[0], "compile"]).hexdigest()
    summary = surfaced["incremental"]["summary"]
    assert [source.rsplit(".", 1)[-1].strip('"') for source in summary["sources"]] == [
        "b5_data_path_runs", "events_common"]
    assert [join["condition"].strip() for join in summary["joins"]] == [
        "current.run_id = run.run_id", "e.run_id = run.run_id", "a.event_day = e.event_day"]
    assert read_published_build_sql(reader, binding, published_version=first_proof["published_version"]) is None
    assert admin.execute("SELECT * FROM b5_fixture.gold ORDER BY event_day").fetchall() == [
        (date.fromisoformat(DAY_1), 1, 3), (date.fromisoformat(DAY_2), 2, 18),
    ]
    tampered = json.loads(body)
    tampered["payload"]["build_sql"]["sql"] += "\n"
    with admin.transaction():
        admin.execute("UPDATE b5_fixture.refresh_stage SET body = %s WHERE ref = %s", (_json(tampered), ref))
        with pytest.raises(ValueError, match="publication binding mismatch"):
            read_published_build_sql(admin, binding)
        assert BatchMartCatalog(admin).build_sql(binding, "daily_event_totals") == {
            "status": "missing", "reason": "invalid_execution_evidence"}
        admin.execute("UPDATE b5_fixture.refresh_stage SET body = %s WHERE ref = %s", (body, ref))

    legacy, impact = _seed_silver(runtime, "legacy", 3, SECOND_EVENTS, second)
    with runtime.store.transaction() as tx:
        runtime._materialize(tx, legacy[0])
    (runtime.work / f"dbt-build-sql-{legacy[0]}.json").unlink()
    with monkeypatch.context() as reuse:
        reuse.setattr(convergence.subprocess, "run", forbid_rebuild)
        gold = _invoke(runtime, "legacy", "refresh_gold", impact)
    quality = _invoke(runtime, "legacy", "check_quality", gold)
    _invoke(runtime, "legacy", "publish", quality)
    assert quality["passed"] is True
    assert read_published_build_sql(reader, binding) is None
    assert admin.execute("SELECT version FROM b5_fixture.refresh_head").fetchone() == (gold["ref"],)
    assert admin.execute(sql.SQL("SELECT count(*) FROM {}").format(runtime._relation(legacy[0]))).fetchone() == (0,)
