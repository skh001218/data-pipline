"""Minimal real Airflow verification for the opted-in CDC collection task."""

from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import time

import pendulum
from airflow import __version__ as airflow_version
from airflow.dag_processing.dagbag import DagBag

from generalization import b2_cdc_ctl as ctl
from generalization import b2_demo as demo
from generalization.b5_batch_ctl import CTL_DDL
from generalization.b5_batch_store import POSTGRES_STAGE_DDL
from generalization.b5_data_model import SILVER_DDL
from verify_b2_demo import owned_container, provision, record
from verify_b2_cdc_ctl import BASE_TIME, checkpoint, emit, order

ENV = "ELP_BATCH_REFRESH_OWNED_CDC"
DAG_ID = "batch_refresh"
TASK_ID = "collect_owned_cdc"
STAGES = ("extract", "commit_bronze", "refresh_silver", "compute_impact",
          "refresh_gold", "check_quality", "publish")


def run_stage(stage, *, dag_id, run_id, data_interval_start, data_interval_end, previous):
    """Exercise the legacy stage contract without repeating B.acceptance."""
    assert dag_id == DAG_ID and run_id
    assert (data_interval_end - data_interval_start).total_seconds() == 600
    index = STAGES.index(stage)
    expected = None if index == 0 else {"ref": STAGES[index - 1]}
    if stage == "publish":
        expected["passed"] = True
    assert previous == expected
    return {"ref": stage, **({"passed": True} if stage == "check_quality" else {})}


def load_dag(path):
    bag = DagBag(dag_folder=path)
    assert not bag.import_errors, bag.import_errors
    dag = bag.dags[DAG_ID]
    assert dag.max_active_runs == 1
    return dag


def run_dag(dag, minute):
    end = pendulum.datetime(2026, 12, 1, 0, minute, tz="UTC")
    run = dag.test(logical_date=end, run_after=end)
    states = {ti.task_id: ti.state for ti in run.get_task_instances()}
    return run, states


def verify(conn, root, source, system_id):
    conn.execute("CREATE ROLE b5_stage_writer")
    conn.execute("CREATE SCHEMA b5_fixture")
    conn.execute(POSTGRES_STAGE_DDL + SILVER_DDL + CTL_DDL + ctl.CDC_CTL_DDL)
    order(conn, "bootstrap", BASE_TIME, "real")
    conn.execute("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", (demo.SLOT,))
    bootstrap = demo.capture(root, "bootstrap", "seed")
    assert bootstrap["added"] == 1

    os.environ.pop(ENV, None)
    default_dag = load_dag(source)
    assert tuple(default_dag.task_ids) == STAGES
    assert not default_dag.get_task("extract").upstream_task_ids

    table = demo.local_catalog(root / "iceberg").load_table(demo.ORDER_LOG)
    config = dict(root=str(root), source_id=ctl.SOURCE, source_table=ctl.TABLE,
                  source_config_sha256=ctl._config(system_id),
                  bronze_uuid=str(table.metadata.table_uuid))
    settings = json.dumps(config)
    os.environ[ENV] = settings
    os.environ["ELP_BATCH_REFRESH_BACKEND"] = "verify_b2_cdc_dag"
    enabled = load_dag(source)
    assert tuple(enabled.task_ids) == (TASK_ID, *STAGES)
    assert enabled.get_task("extract").upstream_task_ids == {TASK_ID}

    with conn.transaction():
        emit(conn, "INSERT", "new-order")
        order(conn, "new-order", BASE_TIME, "simulated_change")
    run, states = run_dag(enabled, 10)
    assert run.state == "success" and states == dict.fromkeys(enabled.task_ids, "success")
    receipt = run.get_task_instance(TASK_ID).xcom_pull(task_ids=TASK_ID)
    saved = checkpoint(conn)
    generation = "airflow:" + sha256(ctl.pgoutput.canonical([DAG_ID, run.run_id]).encode()).hexdigest()
    assert receipt == {**{key: value for key, value in config.items() if key != "root"},
                       "generation": generation, "binding_id": saved["binding_id"],
                       "checkpoint_generation": saved["generation"], "confirmed_lsn": saved["confirmed_lsn"],
                       "bronze_snapshot_id": saved["snapshot_id"], "reused_receipt": False}
    assert generation == saved["generation"]
    assert receipt["confirmed_lsn"] == ctl.pgoutput.confirmed(conn, demo.SLOT) != saved["from_lsn"]
    changes = table.refresh().scan(snapshot_id=receipt["bronze_snapshot_id"]).to_arrow().to_pylist()
    assert sorted((row["op"], row["order_id"]) for row in changes) == [
        ("INSERT", "new-order"), ("SNAPSHOT", "bootstrap"),
    ]

    empty = ctl.collect_owned(settings, dag_id=DAG_ID, run_id="no-change")
    assert (empty["checkpoint_generation"], empty["confirmed_lsn"], empty["bronze_snapshot_id"]) == (
        saved["generation"], saved["confirmed_lsn"], saved["snapshot_id"])
    assert not empty["reused_receipt"]
    with conn.transaction():
        emit(conn, "INSERT", "pending-order")
        order(conn, "pending-order", BASE_TIME, "simulated_change")
    assert ctl.collect_owned(settings, dag_id=DAG_ID, run_id="no-change") == dict(empty, reused_receipt=True)
    assert ctl.collect_owned(settings, dag_id=DAG_ID, run_id=run.run_id) == dict(receipt, reused_receipt=True)
    assert checkpoint(conn) == saved
    assert conn.execute("SELECT count(*) FROM ctl.cdc_capture_run").fetchone() == (2,)

    wrong = json.dumps(dict(config, source_config_sha256="0" * 64))
    try:
        ctl.collect_owned(wrong, dag_id=DAG_ID, run_id="bad-approval")
    except ValueError as error:
        assert str(error) == "CDC capture differs from the approved binding"
    else:
        raise AssertionError("incorrect config approval was accepted")

    # A valid ancestor exists, but it cannot vouch for the newer confirmed LSN.
    conn.execute("UPDATE ctl.cdc_capture_run SET bronze_snapshot_id = %s WHERE generation = %s",
                 (bootstrap["snapshot_id"], generation))
    failed, failed_states = run_dag(enabled, 20)
    assert failed.state == "failed"
    assert failed_states == {TASK_ID: "failed", **dict.fromkeys(STAGES, "upstream_failed")}
    assert ctl.pgoutput.confirmed(conn, demo.SLOT) == saved["confirmed_lsn"]
    assert conn.execute("SELECT count(*) FROM ctl.cdc_capture_run").fetchone() == (2,)
    assert table.refresh().current_snapshot().snapshot_id == saved["snapshot_id"]
    assert conn.execute("SELECT count(*) FROM ctl.capture_run").fetchone() == (0,)
    return dict(airflow=airflow_version, postgres=conn.info.server_version,
                python=sys.version.split()[0], default_tasks=list(default_dag.task_ids),
                run_id=run.run_id, tasks=states, receipt=receipt, retry_reused=True,
                no_change=empty, no_change_retry_reused_with_pending_wal=True,
                invalid_approval_rejected=True, protected_tasks=failed_states,
                slot_unchanged_on_failure=True, incremental_capture_runs=0)


def main():
    root, output, source = map(Path, sys.argv[1:])
    assert root == root.resolve() and len(os.fsencode(root / "s/.s.PGSQL.5432")) < 108
    os.umask(0o077)
    root.mkdir()
    for path in ("s", "iceberg", "pg"):
        (root / path).mkdir()
    (root / "pg").chmod(0o755)
    token, password = secrets.token_hex(8), secrets.token_hex(24)
    cid = owned_container(root, token, password)
    cleanup_name = f"elp-v216-b2-clean-{token}"
    try:
        owner = dict(token=token, container=cid)
        record(root / "owner.json", owner)
        demo.docker("start", cid)
        for _ in range(80):
            ready = subprocess.run([*demo.DOCKER, "exec", cid, "sh", "-c",
                                    'test "$(head -1 "$PGDATA/postmaster.pid" 2>/dev/null)" = 1'],
                                   capture_output=True, timeout=3)
            if ready.returncode == 0 and (root / "s/.s.PGSQL.5432").is_socket():
                break
            time.sleep(0.15)
        else:
            raise RuntimeError("owned PostgreSQL failed to start")
        demo.checked_target(root, credentials=False)
        with closing(demo.connect(root, "postgres", password, read_only=False)) as conn:
            access = provision(conn, owner)
            record(root / "access.json", access)
            result = verify(conn, root, source, access["system_id"])
        record(output / "python-verification.json", result)
    finally:
        try:
            demo.docker("stop", "-t", "5", cid)
        finally:
            demo.docker("rm", "-f", cid)
        assert not any((root / "s").iterdir())
        if (root / "pg/b2data").exists():
            demo.docker("run", "--rm", "--name", cleanup_name, "--pull", "never",
                        "--network", "none", "--read-only", "--cap-drop", "ALL",
                        "--cap-add", "DAC_OVERRIDE", "--entrypoint", "/bin/rm",
                        "--mount", f"type=bind,source={root / 'pg'},target=/pg",
                        demo.IMAGE, "-rf", "/pg/b2data")
        shutil.rmtree(root)
        assert not demo.docker("container", "ls", "-aq", "--filter", f"id={cid}")
        assert not demo.docker("container", "ls", "-aq", "--filter", f"name=^/{cleanup_name}$")
        record(output / "cleanup.json", dict(owned_container_absent=True, cleanup_container_absent=True,
                                              socket_and_lock_absent=True, runtime_absent=not root.exists()))


if __name__ == "__main__":
    main()
