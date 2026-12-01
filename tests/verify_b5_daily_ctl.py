"""Run the linked daily DAG in the private B5 acceptance fixture."""

from datetime import timedelta
import json
import os
from pathlib import Path

from airflow.dag_processing.dagbag import DagBag
from airflow.models.xcom import XComModel
from airflow.serialization.encoders import coerce_to_core_timetable
from airflow.timetables.base import TimeRestriction
from airflow.utils.session import create_session
import pendulum
from sqlalchemy import select

# Reuse fixture setup only. This script owns every run and assertion.
from verify import ROOT, APPROVAL, BIN, admin, emit, prepare, private_json, provision, put
from generalization import b2_capture
from generalization import b5_batch_runtime as binding
from generalization.b5_batch_backend import STAGES, _digest
from generalization.b5_batch_ctl import CTL_DDL, make_linked_runtime
from generalization.b5_batch_daily_ctl import LINKED_DAILY_DDL
from generalization.b5_batch_store import StageTransaction
from generalization.b5_dag_registration import register
from generalization.b5_metricflow import LINKED_CATALOG_DDL, LINKED_SCHEMA, METRIC, discover
from generalization.b5_scd2_link import SCD2_LINK_DDL


def run(dag, end, *, failed=False):
    actual = dag.test(logical_date=end, run_after=end)
    states = {ti.task_id: ti.state for ti in actual.get_task_instances()}
    emit("airflow", dict(dag=dag.dag_id, run=actual.run_id, state=actual.state, tasks=states,
                         start=actual.data_interval_start, end=actual.data_interval_end))
    assert actual.state == ("failed" if failed else "success")
    if dag.dag_id == "batch_refresh":
        assert not failed and states == dict.fromkeys(STAGES, "success")
        return actual.run_id
    assert (actual.data_interval_start, actual.data_interval_end) == (end - timedelta(days=1), end)
    assert states == {"reconcile_and_close": "failed" if failed else "success"}
    if failed:
        return actual.run_id
    with create_session() as session:
        row = session.scalars(select(XComModel).where(
            XComModel.dag_id == dag.dag_id, XComModel.run_id == actual.run_id,
            XComModel.task_id == "reconcile_and_close", XComModel.key == "return_value",
        )).one()
        result = XComModel.deserialize_value(row)
        assert set(result) == {"ref"} and len(result["ref"]) == 64
        return actual.run_id, result


def register_dags():
    code = ROOT / "code/dags"
    daily_file = code / "batch_daily_close.py"
    duplicate = ROOT / "duplicate.py"
    duplicate.write_bytes(daily_file.read_bytes())
    rejected = ROOT / "rejected"
    try:
        register([daily_file, duplicate], rejected)
    except ValueError as exc:
        assert "duplicate DAG ID 'batch_daily_close'" in str(exc) and not rejected.exists()
    else:
        raise AssertionError("duplicate daily registration was accepted")
    folder = ROOT / "dags"
    assert register([code / "batch_refresh.py", daily_file], folder) == ("batch_refresh", "batch_daily_close")
    bag = DagBag(dag_folder=folder)
    assert not bag.import_errors and set(bag.dags) == {"batch_refresh", "batch_daily_close"}
    return bag.dags["batch_refresh"], bag.dags["batch_daily_close"]


def check_schedule(dag):
    assert dag.max_active_runs == 1 and dag.is_paused_upon_creation and not dag.catchup
    assert dag.task_ids == ["reconcile_and_close"]
    timetable = coerce_to_core_timetable(dag.timetable)
    intervals = []
    for offset in range(4):
        info = timetable.next_dagrun_info(
            last_automated_data_interval=intervals[-1] if intervals else None,
            restriction=TimeRestriction(dag.start_date, dag.end_date, catchup=True),
        )
        interval = info.data_interval
        start = pendulum.datetime(2026, 12, 1, tz="UTC").add(days=offset)
        assert (interval.start, interval.end, info.run_after) == (start, start.add(days=1), start.add(days=1))
        intervals.append(interval)
    emit("schedule", [dict(start=i.start, end=i.end) for i in intervals])
    return [interval.end for interval in intervals]


def head_state(conn):
    return {
        **StageTransaction(conn, postgres=True).published(),
        "heads": conn.execute("""
            SELECT d.silver_run_id, m.published_generation, m.published_version,
                   p.generation, c.bronze_head, s.last_published_at
            FROM b5_fixture.data_head d CROSS JOIN ctl.mart_registry m
            JOIN ctl.capture_position p USING (binding_id)
            JOIN ctl.capture_run c ON (p.binding_id, p.generation) = (c.binding_id, c.generation)
            JOIN ctl.source_registry s ON s.binding_id = m.binding_id
        """).fetchall(),
        "counts": conn.execute("""
            SELECT (SELECT count(*) FROM b5_fixture.refresh_stage),
                   (SELECT count(*) FROM silver.b5_data_path_runs),
                   (SELECT count(*) FROM silver.b5_scd2_link_runs),
                   (SELECT count(*) FROM silver.events_common),
                   (SELECT count(*) FROM silver.orders_current),
                   (SELECT count(*) FROM silver.customers_scd2),
                   (SELECT count(*) FROM ctl.capture_run),
                   (SELECT count(*) FROM ctl.refresh_run),
                   (SELECT count(*) FROM b5_fixture.daily_comparison),
                   (SELECT count(*) FROM b5_fixture.alert_outbox)
        """).fetchone(),
    }


def stage(runtime, name, run_id, previous=None):
    end = pendulum.datetime(2026, 12, 2, 0, 10, tz="UTC")
    return runtime.run_stage(name, dag_id="batch_refresh", run_id=run_id, previous=previous,
                             data_interval_start=end.subtract(minutes=10), data_interval_end=end)


def expect_failure(error, callback):
    try:
        callback()
    except (RuntimeError, ValueError) as exc:
        assert error in str(exc)
        emit("rejected", str(exc))
    else:
        raise AssertionError(f"expected {error}")


def check_daily_chain(conn, run_id, result, retail, customer):
    detail, = conn.execute(
        "SELECT detail FROM b5_fixture.daily_comparison WHERE ref = %s", (result["ref"],)
    ).fetchone()
    ctl = conn.execute("""
        SELECT h.version, d.silver_run_id, r.candidate_ref, r.silver_run, r.quality_passed,
               r.generation, p.generation, c.bronze_head, c.baseline_rows, c.added_rows,
               b.retail_snapshot, l.customer_snapshot, l.customer_config_sha256
        FROM b5_fixture.refresh_head h CROSS JOIN b5_fixture.data_head d CROSS JOIN ctl.mart_registry m
        JOIN ctl.refresh_run r ON (m.binding_id, m.published_generation) = (r.binding_id, r.generation)
        JOIN ctl.capture_run c ON (r.binding_id, r.generation) = (c.binding_id, c.generation)
        JOIN ctl.capture_position p ON p.binding_id = r.binding_id
        JOIN silver.b5_data_path_runs b ON b.run_id = r.silver_run
        JOIN silver.b5_scd2_link_runs l ON l.run_id = r.silver_run
    """).fetchone()
    version, silver, _, _, passed, generation, position, bronze, baseline, added, *pins = ctl
    assert ctl[:5] == (detail["published_version"], silver, version, silver, True)
    assert (generation, bronze, pins) == (
        position, detail["bronze"], [retail["head"], customer["head"], customer["config_sha256"]]
    )
    refs = {}
    parent = None
    for name in STAGES:
        ref, raw = conn.execute("""
            SELECT ref, body FROM b5_fixture.refresh_stage
            WHERE dag_id = 'batch_daily_close' AND run_id = %s AND stage = %s
        """, (run_id, name)).fetchone()
        body = json.loads(raw)
        assert body["stage"] == name and body["parent"] == parent and _digest(body) == ref
        assert _digest(body["context"]) == generation
        refs[name] = parent = ref
    assert passed and refs["refresh_gold"] == version
    tiers = conn.execute("""
        SELECT order_id, tier FROM silver.retail_paid_customer_as_of
        WHERE run_id = %s ORDER BY order_id
    """, (silver,)).fetchall()
    assert tiers == [("a", "bronze"), ("b", "silver"), ("c", None)]
    saved, = conn.execute("""
        SELECT detail FROM b5_fixture.alert_outbox WHERE utc_day = %s
    """, (detail["utc_day"],)).fetchone()
    assert saved == {"ref": result["ref"], **detail}
    emit("daily_chain", dict(refs=refs, ctl=ctl, tiers=tiers, detail=detail))
    return detail, (baseline, added)


def verify():
    endpoint = binding.PrivatePostgres(ROOT)
    worker_netns = os.readlink("/proc/self/ns/net")
    assert worker_netns not in {endpoint.owner["network_namespace"], endpoint.owner["host_network_namespace"]}
    assert [row.split(":")[0].strip() for row in
            Path("/proc/net/dev").read_text().splitlines()[2:]] == ["lo"]
    emit("isolation", dict(worker_netns=worker_netns, system_identifier=endpoint.owner["system_identifier"]))
    provision(endpoint)
    refresh, daily = register_dags()
    clean_end, repair_end, drift_end, rejected_end = check_schedule(daily)
    approval, retail, customer = prepare()
    private_json(APPROVAL, approval)

    with admin(endpoint, binding.DATABASE) as conn, admin(endpoint, binding.DATABASE) as observer:
        conn.execute(CTL_DDL + SCD2_LINK_DDL + LINKED_CATALOG_DDL + LINKED_DAILY_DDL)
        conn.execute("""
            GRANT SELECT, INSERT ON silver.b5_scd2_link_runs, silver.orders_current,
                silver.customers_scd2 TO b5_stage_writer;
            GRANT SELECT ON silver.customers_current, silver.retail_paid_customer_as_of TO b5_stage_writer;
        """)
        runtime = make_linked_runtime()
        put(conn, "base", 1, "2026-12-01T20:00:00Z", 50)
        put(conn, "watermark", 2, "2026-12-01T23:30:00Z", 100)
        seed = run(refresh, clean_end)
        before = head_state(observer)
        # A real refresh transaction owns the common row lock throughout this DagRun.
        with runtime.store.transaction():
            blocked = run(daily, clean_end, failed=True)
            assert head_state(observer) == before
        clean_run, clean_ref = run(daily, clean_end)
        clean = head_state(observer)
        assert clean["heads"] == before["heads"] and clean["counts"][-2:] == (1, 0)
        assert conn.execute("SELECT mismatch, ref FROM b5_fixture.daily_comparison").fetchone() == (
            False, clean_ref["ref"])
        assert clean["gold"] == [["2026-12-01", 2, 150]]

        put(conn, "missed_previous_day", 3, "2026-11-30T23:59:59.123456Z", 5)
        put(conn, "missed_same_day", 4, "2026-12-01T19:00:00Z", 10)
        stale = stage(runtime, "extract", "stale_capture")
        before_failure = head_state(observer)
        conn.execute("""
            CREATE FUNCTION b5_fixture.fail_daily() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NOT EXISTS (
                   SELECT FROM b5_fixture.refresh_head h CROSS JOIN b5_fixture.data_head d
                   CROSS JOIN ctl.mart_registry m
                   JOIN ctl.refresh_run r ON (m.binding_id, m.published_generation) = (r.binding_id, r.generation)
                   JOIN ctl.capture_position p ON (p.binding_id, p.generation) = (r.binding_id, r.generation)
                   JOIN silver.b5_scd2_link_runs l ON l.run_id = r.silver_run
                   JOIN b5_fixture.refresh_stage s ON s.ref = r.publish_ref
                   WHERE h.version = r.candidate_ref AND d.silver_run_id = r.silver_run
                     AND r.quality_passed AND h.version = NEW.detail->>'published_version'
                     AND s.dag_id = 'batch_daily_close'
                   ) OR (SELECT count(*) FROM b5_fixture.applied) <> 4
                     OR (SELECT sum(amount_minor_sum) FROM b5_fixture.gold) <> 165 THEN
                    RAISE EXCEPTION 'daily transaction failed to stage the full linked publication';
                END IF;
                RAISE EXCEPTION 'injected failure after linked daily Gold, heads and outbox';
            END $$;
            CREATE TRIGGER fail_daily AFTER INSERT ON b5_fixture.alert_outbox
            FOR EACH ROW EXECUTE FUNCTION b5_fixture.fail_daily();
        """)
        failed = run(daily, repair_end, failed=True)
        assert head_state(observer) == before_failure
        with b2_capture.catalog(ROOT / "bronze") as catalog:
            bronze_ids = sorted(catalog.load_table(b2_capture.LOG).scan(
                selected_fields=("event_id",)).to_arrow()["event_id"].to_pylist())
        assert bronze_ids == ["base", "missed_previous_day", "missed_same_day", "watermark"]
        emit("rollback", dict(prior=before_failure, surviving_bronze=bronze_ids))
        expect_failure("stale Bronze extract",
                       lambda: stage(runtime, "commit_bronze", "stale_capture", stale))
        conn.execute("DROP TRIGGER fail_daily ON b5_fixture.alert_outbox")
        repair_run, repair_ref = run(daily, repair_end)
        detail, counts = check_daily_chain(conn, repair_run, repair_ref, retail, customer)
        assert counts == (2, 2) and detail["missing_keys"] == bronze_ids[1:3]
        repaired = head_state(observer)
        source = [[day, count, amount] for day, count, amount in conn.execute("""
            SELECT (created_at AT TIME ZONE 'UTC')::date::text,
                   count(*), sum((payload::jsonb->>'amount_minor')::bigint)::bigint
            FROM b2.app_events GROUP BY 1 ORDER BY 1
        """)]
        assert repaired["gold"] == source == [["2026-11-30", 1, 5], ["2026-12-01", 3, 160]]
        assert repaired["applied"] == bronze_ids
        publish_ref, = conn.execute("""
            SELECT ref FROM b5_fixture.refresh_stage
            WHERE dag_id = 'batch_daily_close' AND run_id = %s AND stage = 'publish'
        """, (repair_run,)).fetchone()
        assert discover(endpoint, BIN) == {
            "metrics": [METRIC], "relation": f"{LINKED_SCHEMA}.gold",
            "version": detail["published_version"], "publish_ref": publish_ref,
            "run_id": repair_run, "rows": [(day, count) for day, count, _ in source],
        }
        assert run(daily, repair_end)[1] == repair_ref and head_state(observer) == repaired

        previous = None
        for name in STAGES[:-1]:
            previous = stage(runtime, name, "stale_publish", previous)
        assert previous["passed"]
        conn.execute("UPDATE b5_fixture.gold SET amount_minor_sum = -1 WHERE event_day = '2026-12-01'")
        conn.execute("INSERT INTO b5_fixture.gold VALUES ('2026-11-29', 1, 999)")
        drift_run, drift_ref = run(daily, drift_end)
        drift, counts = check_daily_chain(conn, drift_run, drift_ref, retail, customer)
        assert counts == (4, 0) and not drift["missing_keys"] and not drift["unapplied_keys"]
        assert drift["incremental"][0] == ["2026-11-29", 1, 999]
        fixed = head_state(observer)
        assert fixed["gold"] == source and fixed["applied"] == bronze_ids
        expect_failure("B5 publication base changed",
                       lambda: stage(runtime, "publish", "stale_publish", previous))
        APPROVAL.unlink()
        unapproved = run(daily, rejected_end, failed=True)
        assert head_state(observer) == fixed
        private_json(APPROVAL, approval)

        put(conn, "next_refresh", 5, "2026-12-02T00:05:00Z", 9)
        next_run = run(refresh, clean_end.add(minutes=10))
        final = head_state(observer)
        assert final["gold"] == source + [["2026-12-02", 1, 9]]
        assert final["applied"] == sorted(bronze_ids + ["next_refresh"])
        assert final["heads"][0][1] == final["heads"][0][3]
        return dict(result="PASS", seed=seed, overlap=blocked, clean=clean_run, failure=failed,
                    repair=repair_run, repaired_gold=repaired["gold"], repair_ref=repair_ref,
                    drift=drift_run, unapproved=unapproved, refresh_after_daily=next_run, final=final)


if __name__ == "__main__":
    report = verify()
    emit("verification", report)
    (ROOT / "verification.json").write_text(json.dumps(report, indent=2, default=str) + "\n")
