"""Run the opt-in DAG against private PostgreSQL, real pgoutput and linked Silver."""
from contextlib import closing
from datetime import timedelta
import json
import os
from pathlib import Path
from unittest.mock import patch

from sqlalchemy.exc import OperationalError

import pendulum
from airflow.dag_processing.dagbag import DagBag

from generalization import b2_approved_cdc_silver as adapter
from generalization import b2_cdc_ctl as cdc, b2_demo as demo
from generalization.b5_batch_backend import STAGES
from generalization.b5_batch_ctl import CTL_DDL
from generalization.b5_batch_daily_close import SOURCE_GOLD
from generalization.b5_batch_runtime import DATABASE, PrivatePostgres
from generalization.b5_batch_store import StageTransaction
from generalization.b5_convergence import approval_scope, postgres_policy_sha256
from generalization.b5_dag_registration import register
from generalization.b5_scd2_link import SCD2_LINK_DDL
from verify import APPROVAL, ROOT, admin, emit, prepare, private_json, provision, put
from verify_b2_cdc_ctl import emit as attribution, order
from verify_b2_demo import insert, provision as provision_cdc

TASK = "collect_owned_cdc"
ENV = "ELP_BATCH_REFRESH_OWNED_CDC"
END = pendulum.datetime(2026, 12, 2, tz="UTC")
BOUNDARY = pendulum.datetime(2026, 12, 1, 0, 4, tz="UTC")


def refresh(dag, minutes, *, accepted):
    end = END.add(minutes=minutes)
    run = dag.test(logical_date=end, run_after=end)
    states = {ti.task_id: ti.state for ti in run.get_task_instances()}
    assert (run.data_interval_start, run.data_interval_end) == (end - timedelta(minutes=10), end)
    expected = (dict.fromkeys((TASK, *STAGES), "success") if accepted else
                {TASK: "success", "extract": "failed", **dict.fromkeys(STAGES[1:], "upstream_failed")})
    assert states == expected, (states, run.state)
    assert run.state == ("success" if accepted else "failed")
    receipt = run.get_task_instance(TASK).xcom_pull(task_ids=TASK)
    return run.run_id, receipt, states


def state(conn):
    tables = (
        "b5_fixture.refresh_stage", "b5_fixture.refresh_head", "b5_fixture.data_head",
        "ctl.source_registry", "ctl.mart_registry", "ctl.capture_position", "ctl.capture_run",
        "ctl.refresh_run", "silver.b5_data_path_runs", "silver.b5_scd2_link_runs",
        "silver.events_common", "silver.orders_current", "silver.customers_scd2",
    )
    return {
        "published": StageTransaction(conn, postgres=True).published(),
        "tables": {table: conn.execute(
            f"SELECT to_jsonb(t) FROM {table} t ORDER BY to_jsonb(t)"
        ).fetchall() for table in tables},
    }


def approve(retail, customer):
    # This explicit fixture-owner action runs outside the DAG and backend.
    private_json(ROOT / "retail.json", retail)
    policy = postgres_policy_sha256(retail, customer)
    private_json(APPROVAL, approval_scope((ROOT / "source.json").read_bytes(), policy))


def verify():
    endpoint = PrivatePostgres(ROOT)
    netns = os.readlink("/proc/self/ns/net")
    assert netns not in {endpoint.owner["network_namespace"], endpoint.owner["host_network_namespace"]}
    assert [line.split(":")[0].strip() for line in Path("/proc/net/dev").read_text().splitlines()[2:]] == ["lo"]
    assert not Path("/run/docker.sock").exists()
    provision(endpoint)
    _, old_retail, customer = prepare()
    with admin(endpoint, "postgres") as conn:
        conn.execute("CREATE ROLE postgres LOGIN SUPERUSER")
        conn.execute("CREATE DATABASE elp_b2_demo")

    location = ROOT / "iceberg"
    location.mkdir(mode=0o700)
    with closing(demo.connect(ROOT, "postgres", "", read_only=False)) as source:
        access = provision_cdc(source, {})
        assert access["system_id"] == endpoint.owner["system_identifier"]
        source.execute("CREATE SCHEMA ctl")
        source.execute(cdc.CDC_CTL_DDL)
        insert(source, "orders", "corrected", dict(customer_id="fixture",
               paid_at=BOUNDARY.subtract(microseconds=1), is_cancel_invoice=False),
               "simulated_change", BOUNDARY.subtract(days=1))
        order(source, "deleted", BOUNDARY, "simulated_change")
        source.execute("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", (demo.SLOT,))

        def local_owner_gate(root):
            assert root == ROOT and PrivatePostgres(root).owner == endpoint.owner
            with endpoint.socket_host():
                assert not any(path.is_symlink() for path in location.rglob("*"))
            return access

        with patch.object(demo, "checked_target", local_owner_gate):
            seed = demo.capture(ROOT, "bootstrap", "test-bootstrap")
            assert seed["added"] == 2
            with demo.local_catalog(location) as catalog:
                table = catalog.load_table(demo.ORDER_LOG)
                scope = dict(root=str(ROOT), source_id=cdc.SOURCE, source_table=cdc.TABLE,
                             source_config_sha256=cdc._config(access["system_id"]),
                             bronze_uuid=str(table.metadata.table_uuid))
            settings = json.dumps(scope, sort_keys=True)
            os.environ[ENV] = settings
            assert register([ROOT / "code/dags/batch_refresh.py"], ROOT / "dags") == ("batch_refresh",)
            bag = DagBag(dag_folder=ROOT / "dags")
            assert not bag.import_errors
            dag = bag.dags["batch_refresh"]
            assert tuple(dag.task_ids) == (TASK, *STAGES)

            with source.transaction():
                attribution(source, "INSERT", "new")
                insert(source, "orders", "new", dict(customer_id="fixture",
                       paid_at=BOUNDARY.subtract(microseconds=1), is_cancel_invoice=False),
                       "simulated_change", BOUNDARY.subtract(days=1))
                attribution(source, "UPDATE", "corrected")
                source.execute("UPDATE b2_demo.orders SET paid_at=%s WHERE order_id='corrected'", (BOUNDARY,))
                attribution(source, "DELETE", "deleted")
                source.execute("DELETE FROM b2_demo.orders WHERE order_id='deleted'")
            captured = cdc.collect_owned(settings, dag_id="batch_refresh", run_id="fixture-preapproval")
            retail = dict(head=[captured["bronze_uuid"], captured["bronze_snapshot_id"]],
                          config_sha256=captured["source_config_sha256"])
            assert retail["head"][1] != seed["snapshot_id"]
            assert old_retail["head"][0] != retail["head"][0]
            with adapter._catalog(ROOT) as catalog:
                table = catalog.load_table(demo.ORDER_LOG)
                with catalog.engine.connect() as conn:
                    assert conn.exec_driver_sql("PRAGMA database_list").fetchone()[2] == str(location / "catalog.sqlite")
                    try:
                        conn.exec_driver_sql("CREATE TABLE must_be_read_only (a int)")
                    except OperationalError as exc:
                        assert "readonly database" in str(exc)
                    else:
                        raise AssertionError("CDC reader connection is writable")
                rows = table.scan(snapshot_id=retail["head"][1]).to_arrow().to_pylist()
            assert sorted((row["op"], row["order_id"]) for row in rows) == [
                ("DELETE", "deleted"), ("INSERT", "new"), ("SNAPSHOT", "corrected"),
                ("SNAPSHOT", "deleted"), ("UPDATE", "corrected"),
            ]
            approve(retail, customer)
            files = [APPROVAL, ROOT / "retail.json", ROOT / "customer.json"]
            approved = {file: file.read_bytes() for file in files}
            with admin(endpoint, DATABASE) as target:
                target.execute(CTL_DDL + SCD2_LINK_DDL)
                target.execute("""
                    GRANT SELECT, INSERT ON silver.b5_scd2_link_runs, silver.orders_current,
                        silver.customers_scd2 TO b5_stage_writer;
                    GRANT SELECT ON silver.customers_current, silver.retail_paid_customer_as_of TO b5_stage_writer;
                """)
                put(target, "rees-only", 1, "2026-12-01T23:31:00Z", 100)
                run_id, receipt, tasks = refresh(dag, 0, accepted=True)
                assert receipt["checkpoint_generation"] == captured["generation"]
                assert receipt["confirmed_lsn"] == cdc.pgoutput.confirmed(source, demo.SLOT)
                assert receipt["bronze_snapshot_id"] == retail["head"][1]
                assert receipt["generation"] != captured["generation"]
                assert cdc._position(source)[2:5] == (captured["generation"], receipt["confirmed_lsn"],
                                                      receipt["bronze_snapshot_id"])
                assert {file: file.read_bytes() for file in files} == approved
                assert target.execute(SOURCE_GOLD).fetchall() == [("2026-12-01", 1, 100)]
                first = state(target)
                assert first["published"]["gold"] == [["2026-12-01", 1, 100]]
                assert first["published"]["applied"] == ["rees-only"]
                silver_run, = target.execute("SELECT silver_run_id FROM b5_fixture.data_head").fetchone()
                pins = target.execute("""
                    SELECT b.retail_snapshot, b.retail_config_sha256, l.customer_snapshot
                    FROM silver.b5_data_path_runs b JOIN silver.b5_scd2_link_runs l USING (run_id)
                    WHERE run_id = %s
                """, (silver_run,)).fetchone()
                assert pins == (retail["head"], retail["config_sha256"], customer["head"])
                assert target.execute("""
                    SELECT order_id, paid_at FROM silver.orders_current WHERE run_id = %s ORDER BY order_id
                """, (silver_run,)).fetchall() == [
                    ("corrected", BOUNDARY), ("new", BOUNDARY.subtract(microseconds=1)),
                ]
                linked = target.execute("""
                    SELECT order_id, event_id, event_ts_utc, tier FROM silver.retail_paid_customer_as_of
                    WHERE run_id = %s ORDER BY order_id
                """, (silver_run,)).fetchall()
                assert linked == [
                    ("corrected", "online_retail_ii:orders:corrected:order_paid", BOUNDARY, "silver"),
                    ("new", "online_retail_ii:orders:new:order_paid", BOUNDARY.subtract(microseconds=1), "bronze"),
                ]
                emit("accepted", dict(run_id=run_id, tasks=tasks, receipt=receipt, pins=pins, silver_run=silver_run,
                                      linked=linked, gold=first["published"], bronze_operations=[
                                          (r["op"], r["order_id"]) for r in rows]))

                for field, value in (
                    ("generation", captured["generation"]), ("source_id", "rees46"),
                    ("source_table", "b2.app_events"), ("source_config_sha256", "0" * 64),
                    ("bronze_uuid", old_retail["head"][0]), ("bronze_snapshot_id", seed["snapshot_id"]),
                ):
                    try:
                        adapter._require_pin(scope, dict(receipt, **{field: value}), retail, "batch_refresh", run_id)
                    except ValueError:
                        continue
                    raise AssertionError(f"Incorrect receipt field admitted: {field}")

                APPROVAL.unlink()
                missing = refresh(dag, 10, accepted=False)
                assert not APPROVAL.exists() and state(target) == first
                APPROVAL.write_bytes(approved[APPROVAL])

                approve(old_retail, customer)
                wrong = refresh(dag, 20, accepted=False)
                assert state(target) == first
                for file, content in approved.items():
                    file.write_bytes(content)

                with source.transaction():
                    attribution(source, "INSERT", "not-approved")
                    order(source, "not-approved", BOUNDARY, "simulated_change")
                newer = refresh(dag, 30, accepted=False)
                assert newer[1]["bronze_snapshot_id"] != receipt["bronze_snapshot_id"]
                assert cdc._position(source)[2:5] == (newer[1]["generation"], newer[1]["confirmed_lsn"],
                                                      newer[1]["bronze_snapshot_id"])
                assert {file: file.read_bytes() for file in files} == approved
                assert state(target) == first
                emit("rejected", dict(missing=missing, wrong_approved_pin=wrong, unapproved_new_snapshot=newer,
                                      receipt_fields_rejected=6, existing_state_and_keys_preserved=True))

    emit("fixture_isolation", dict(worker_netns=netns, socket_only=True, catalog_read_only=True,
                                  docker_owner_lookup="substituted with private socket identity validation"))
    print("B2 APPROVED CDC SILVER PASS", flush=True)


if __name__ == "__main__":
    verify()
