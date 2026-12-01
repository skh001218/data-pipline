"""Verify MetricFlow against an atomically repaired daily publication in the private fixture."""

from datetime import UTC, datetime, timedelta
import os
from pathlib import Path
import sys

from verify import APPROVAL, BIN, ROOT, admin, emit, prepare, private_json, provision, put
from generalization.b5_batch_backend import STAGES
from generalization.b5_batch_ctl import CTL_DDL, make_linked_runtime
from generalization.b5_batch_daily_close import DAG_ID, SOURCE_GOLD
from generalization.b5_batch_daily_ctl import LINKED_DAILY_DDL, run_daily_close
from generalization.b5_batch_runtime import DATABASE, PrivatePostgres
from generalization.b5_metricflow import LINKED_CATALOG_DDL, LINKED_SCHEMA, METRIC, discover
from generalization.b5_scd2_link import SCD2_LINK_DDL


def verify():
    endpoint = PrivatePostgres(ROOT)
    worker_netns = os.readlink("/proc/self/ns/net")
    assert worker_netns not in {endpoint.owner["network_namespace"], endpoint.owner["host_network_namespace"]}
    assert [line.split(":")[0].strip() for line in
            Path("/proc/net/dev").read_text().splitlines()[2:]] == ["lo"]
    emit("isolation", {"worker_netns": worker_netns, "system_identifier": endpoint.owner["system_identifier"]})
    provision(endpoint)
    approval, _, _ = prepare()
    private_json(APPROVAL, approval)

    midnight = datetime(2026, 12, 2, tzinfo=UTC)
    with admin(endpoint, DATABASE) as conn:
        conn.execute(CTL_DDL + SCD2_LINK_DDL + LINKED_CATALOG_DDL + LINKED_DAILY_DDL)
        conn.execute("""
            GRANT SELECT, INSERT ON silver.b5_scd2_link_runs, silver.orders_current,
                silver.customers_scd2 TO b5_stage_writer;
            GRANT SELECT ON silver.customers_current, silver.retail_paid_customer_as_of TO b5_stage_writer;
        """)
        put(conn, "initial", 1, "2026-12-01T23:30:00Z", 100)
        runtime = make_linked_runtime()
        previous = None
        for stage in STAGES:
            previous = runtime.run_stage(
                stage, dag_id="batch_refresh", run_id="seed", previous=previous,
                data_interval_start=midnight - timedelta(minutes=10), data_interval_end=midnight,
            )
        put(conn, "recovered", 2, "2026-11-30T23:59:59.123456Z", 5)

        run_id = "daily_catalog_repair"
        comparison = run_daily_close(
            dag_id=DAG_ID, run_id=run_id, data_interval_start=midnight,
            data_interval_end=midnight + timedelta(days=1),
        )
        version, publish_ref, detail = conn.execute("""
            SELECT h.version, s.ref, d.detail
            FROM b5_fixture.refresh_head h
            JOIN b5_fixture.refresh_stage s ON s.dag_id = %s AND s.run_id = %s AND s.stage = 'publish'
            JOIN b5_fixture.daily_comparison d ON d.ref = %s
            WHERE h.singleton = 1
        """, (DAG_ID, run_id, comparison["ref"])).fetchone()
        source = conn.execute(SOURCE_GOLD).fetchall()
        assert detail["missing_keys"] == ["recovered"]
        assert detail["published_version"] == version and detail["base_version"] != version
        assert publish_ref != previous["ref"]
        assert source == [("2026-11-30", 1, 5), ("2026-12-01", 1, 100)]
        expected = {"metrics": [METRIC], "relation": f"{LINKED_SCHEMA}.gold", "version": version,
                    "publish_ref": publish_ref, "run_id": run_id,
                    "rows": [(day, count) for day, count, _ in source]}

        commands = []

        def record_cli(event, args):
            if event == "subprocess.Popen":
                commands.append((Path(args[0]).name, args[1][1:3]))

        sys.addaudithook(record_cli)
        actual = discover(endpoint, BIN)
        assert actual == expected
        assert commands == [
            ("dbt", ["parse"]), ("mf", ["list", "metrics"]), ("mf", ["query", "--metrics"]),
        ]
        emit("approved_repaired_gold", {"result": actual, "commands": commands, "comparison": comparison,
                                       "full_source_rows": source})

        APPROVAL.unlink()
        commands.clear()
        assert discover(endpoint, BIN) is None
        assert commands == []
        emit("approval_absent", {"result": None, "commands": commands, "version": version})


if __name__ == "__main__":
    verify()
