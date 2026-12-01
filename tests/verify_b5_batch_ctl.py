"""Read back the real ctl, Iceberg, Silver and Gold transaction boundaries."""
from datetime import UTC, datetime, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace

import psycopg

from batch_refresh import STAGES, _run_stage
from generalization import b2_capture, b2_demo, b5_batch_runtime as binding
from generalization.b5_batch_backend import _digest
from generalization.b5_batch_ctl import CTL_DDL, SOURCE, TABLE
from generalization.b5_batch_store import POSTGRES_STAGE_DDL, StageTransaction
from generalization.b5_convergence import DATA_HEAD_DDL, approval_scope, dbt_project_sha256
from generalization.b5_data_model import SILVER_DDL
from verify_runtime import DDL, GRANTS, admin, put


ROOT = Path(os.environ[binding.ROOT_ENV])
DAY = "2026-12-01"
START = datetime(2026, 12, 1, 0, 10, tzinfo=UTC)
STAMP_1 = START.isoformat()
STAMP_2 = (START + timedelta(minutes=2)).isoformat()


def private_json(path, value):
    body = json.dumps(value, sort_keys=True).encode()
    path.write_bytes(body)
    path.chmod(0o600)
    return body


def setup(endpoint):
    with admin(endpoint, "postgres") as conn:
        assert conn.execute("""
            SELECT (pg_control_system()).system_identifier::text,
                   inet_server_addr(), inet_server_port(), current_setting('listen_addresses')
        """).fetchone() == (endpoint.owner["system_identifier"], None, None, "")
        conn.execute("CREATE DATABASE elp_b5_runtime")
    with admin(endpoint, binding.DATABASE) as conn:
        conn.execute(DDL + POSTGRES_STAGE_DDL + GRANTS + SILVER_DDL + DATA_HEAD_DDL + CTL_DDL)
        conn.execute("""
            REVOKE ALL ON SCHEMA public FROM PUBLIC;
            CREATE ROLE b5_dbt_candidate LOGIN;
            GRANT CONNECT ON DATABASE elp_b5_runtime TO b5_dbt_candidate;
            GRANT EXECUTE ON FUNCTION pg_control_system() TO
                b5_dbt_candidate, b5_source_reader, b5_stage_writer;
            CREATE SCHEMA t2_b5_data_convergence AUTHORIZATION b5_dbt_candidate;
            GRANT USAGE ON SCHEMA t2_b5_data_convergence TO b5_stage_writer;
            ALTER DEFAULT PRIVILEGES FOR ROLE b5_dbt_candidate IN SCHEMA t2_b5_data_convergence
                GRANT SELECT ON TABLES TO b5_stage_writer;
            GRANT USAGE ON SCHEMA silver TO b5_stage_writer, b5_dbt_candidate;
            GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA silver TO b5_stage_writer;
            GRANT SELECT ON ALL TABLES IN SCHEMA silver TO b5_dbt_candidate;
            GRANT SELECT, UPDATE ON b5_fixture.data_head TO b5_stage_writer;
        """)
        assert conn.execute("""
            SELECT has_schema_privilege('b5_source_reader', 'ctl', 'USAGE'),
                   has_schema_privilege('b5_dbt_candidate', 'ctl', 'USAGE')
        """).fetchone() == (False, False)

    # Seed the required Retail input once as a synthetic pinned snapshot.
    retail_hash = sha256(b"ctl proof synthetic Retail snapshot").hexdigest()
    with b2_capture.catalog(ROOT / "bronze") as catalog:
        catalog.create_namespace(b2_capture.NAMESPACE)
        catalog.create_table(b2_capture.LOG, b2_capture.LOG_SCHEMA)
        table = catalog.create_table(b2_demo.ORDER_LOG, b2_capture.CDC_SCHEMA)
        row = dict(b2_demo.metadata("orders", "cdc", "simulated_change", retail_hash, "ctl-retail"),
                   end_lsn="0/1", ordinal=1, xid=None, committed_at=None, op="SNAPSHOT",
                   order_id="retail_ctl", before=None,
                   after=json.dumps({"order_id": "retail_ctl", "paid_at": STAMP_1}))
        committed = b2_capture.commit_rows(table, b2_capture.CDC_SCHEMA, [row],
                                           ("end_lsn", "ordinal"), retail_hash, None)
        retail = {"head": [str(table.metadata.table_uuid), committed["snapshot_id"]],
                  "config_sha256": retail_hash}
    private_json(ROOT / "retail.json", retail)
    config = {
        "contract_version": 2, "source_id": SOURCE,
        "connection": {"kind": "postgres", "secret_ref": "FIXTURE_UNUSED", "read_from": "replica_or_cdc"},
        "tables": {TABLE: {"role": "event_stream", "key": "event_id", "time": "created_at",
                           "capture": "incremental", "overlap_minutes": 15}},
    }
    config_path = ROOT / "source.json"
    source_bytes = private_json(config_path, config)
    private_json(ROOT / "publication-approval.json",
                 approval_scope(source_bytes, _digest([dbt_project_sha256(), retail])))
    return config_path, source_bytes


def invoke(run_id, stage, previous):
    minute = 20 if run_id == "ctl_initial" else 30
    end = START.replace(minute=minute)
    return _run_stage(stage, previous, SimpleNamespace(dag_id="batch_refresh", run_id=run_id),
                      data_interval_start=end - timedelta(minutes=10), data_interval_end=end)


def run_until(run_id, stop):
    refs = {}
    previous = None
    for stage in STAGES[:STAGES.index(stop) + 1]:
        previous = refs[stage] = invoke(run_id, stage, previous)
    return refs


def capture(conn):
    return conn.execute("""
        SELECT s.source_config_sha256, s.model_config_sha256, s.input_version, s.system_identifier,
               s.capture_method, r.generation, r.bronze_ref, r.base_head, r.bronze_head,
               r.watermark_before, r.watermark, r.overlap_seconds, r.baseline_rows, r.added_rows,
               r.xmin::text, p.xmin::text, b.xmin::text, b.body::jsonb
        FROM ctl.source_registry s JOIN ctl.capture_position p USING (binding_id)
        JOIN ctl.capture_run r USING (binding_id, generation)
        JOIN b5_fixture.refresh_stage b ON b.ref = r.bronze_ref
    """).fetchone()


def published(conn):
    return conn.execute("""
        SELECT m.published_generation, m.published_version, d.silver_run_id, h.version,
               r.publish_ref, s.last_published_at, m.xmin::text, d.xmin::text, h.xmin::text,
               r.xmin::text, s.xmin::text, p.xmin::text, g.xmin::text, a.xmin::text
        FROM ctl.source_registry s JOIN ctl.mart_registry m USING (binding_id)
        JOIN ctl.refresh_run r ON (r.binding_id, r.generation) = (m.binding_id, m.published_generation)
        JOIN b5_fixture.refresh_stage p ON p.ref = r.publish_ref
        CROSS JOIN b5_fixture.data_head d CROSS JOIN b5_fixture.refresh_head h
        CROSS JOIN b5_fixture.gold g CROSS JOIN b5_fixture.applied a
        ORDER BY g.event_day, a.event_id
    """).fetchall()


def verify():
    endpoint = binding.PrivatePostgres(ROOT)
    worker_ns = os.readlink("/proc/self/ns/net")
    assert worker_ns not in {endpoint.owner["network_namespace"], endpoint.owner["host_network_namespace"]}
    assert [line.split(":")[0].strip() for line in Path("/proc/net/dev").read_text().splitlines()[2:]] == ["lo"]
    path, raw = setup(endpoint)
    with admin(endpoint, binding.DATABASE) as conn:
        observer = StageTransaction(conn, postgres=True)
        put(conn, "app_initial", 1, STAMP_1, 7)
        first_refs = run_until("ctl_initial", "publish")
        first = capture(conn)
        first_publication = published(conn)
        first_gold = observer.published()
        assert first[:2] == (sha256(raw).hexdigest(), binding.CONFIG_SHA256)
        assert first[3:7] == (endpoint.owner["system_identifier"], "incremental",
                              _digest(first[-1]["context"]), first_refs["commit_bronze"]["ref"])
        assert first[2] == first[-1]["context"]["input_version"]
        assert first[7] == [first[8][0], None] and first[8] == first[-1]["payload"]["head"]
        assert first[9:14] == (None, START, 900, 0, 1)
        assert len(set(first[14:17])) == 1
        assert first_gold == {"version": first_refs["refresh_gold"]["ref"],
                              "gold": [[DAY, 1, 7]], "applied": ["app_initial"]}
        one, = first_publication
        assert one[:5] == (first[5], first_gold["version"], first[5][:40], first_gold["version"],
                           first_refs["publish"]["ref"])
        assert one[5] is not None and len(set(one[6:])) == 1

        put(conn, "app_increment", 2, STAMP_2, 11)
        second_refs = run_until("ctl_increment", "check_quality")
        assert second_refs["check_quality"]["passed"] is True
        second = capture(conn)
        assert second[:5] == first[:5] and second[5] != first[5]
        assert second[5:8] == (_digest(second[-1]["context"]), second_refs["commit_bronze"]["ref"], first[8])
        assert second[8] == second[-1]["payload"]["head"] and second[8][0] == first[8][0]
        assert second[8][1] != first[8][1] and len(set(second[14:17])) == 1
        assert second[9:14] == (START, datetime.fromisoformat(STAMP_2), 900, 1, 1)
        with b2_capture.catalog(ROOT / "bronze") as catalog:
            table = catalog.load_table(b2_capture.LOG)
            assert second[8] == [str(table.metadata.table_uuid), table.current_snapshot().snapshot_id]
            assert sorted(table.scan().to_arrow()["event_id"].to_pylist()) == ["app_increment", "app_initial"]

        candidate = conn.execute("""
            SELECT r.silver_run, i.app_snapshot, i.previous_run_id,
                   r.affected_days, r.pending_keys, r.candidate_ref, r.quality_ref, r.quality_passed
            FROM ctl.refresh_run r JOIN silver.b5_data_path_runs i ON i.run_id = r.silver_run
            WHERE r.generation = %s
        """, (second[5],)).fetchone()
        assert candidate == (second[5][:40], second[8], first[5][:40], [DAY], 1,
                             second_refs["refresh_gold"]["ref"], second_refs["check_quality"]["ref"], True)
        _, raw_candidate = observer.load("batch_refresh", "ctl_increment", "refresh_gold")
        assert json.loads(raw_candidate)["payload"]["rows"] == [[DAY, 2, 18]]

        # Changing the source bytes must fail before the pending generation can publish.
        path.write_bytes(raw + b"\n")
        try:
            invoke("ctl_increment", "publish", second_refs["check_quality"])
        except ValueError as exc:
            assert str(exc) == "B5 ctl source binding changed"
        else:
            raise AssertionError("changed source configuration was accepted")
        finally:
            path.write_bytes(raw)

        # Fail at the final ctl write, after the backend's Gold, Silver head and stage writes.
        conn.execute("""
            CREATE FUNCTION ctl.fail_mart_update() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM b5_fixture.refresh_head WHERE version = NEW.published_version
                ) OR NOT EXISTS (
                    SELECT 1 FROM b5_fixture.gold WHERE event_count = 2 AND amount_minor_sum = 18
                ) OR NOT EXISTS (
                    SELECT 1 FROM b5_fixture.applied WHERE event_id = 'app_increment'
                ) OR NOT EXISTS (
                    SELECT 1 FROM ctl.refresh_run r JOIN b5_fixture.data_head d
                        ON d.silver_run_id = r.silver_run
                    JOIN b5_fixture.refresh_stage p ON p.ref = r.publish_ref
                    WHERE r.generation = NEW.published_generation AND p.stage = 'publish'
                ) THEN
                    RAISE EXCEPTION 'ctl rollback fixture reached the wrong boundary';
                END IF;
                RAISE EXCEPTION 'ctl rollback fixture at mart registry update';
            END $$;
            CREATE TRIGGER fail_mart_update BEFORE UPDATE ON ctl.mart_registry
                FOR EACH ROW EXECUTE FUNCTION ctl.fail_mart_update();
        """)
        try:
            invoke("ctl_increment", "publish", second_refs["check_quality"])
        except psycopg.errors.RaiseException as exc:
            assert exc.diag.message_primary == "ctl rollback fixture at mart registry update"
        else:
            raise AssertionError("injected failure did not abort publishing")

        assert capture(conn) == second
        assert published(conn) == first_publication and observer.published() == first_gold
        assert observer.load("batch_refresh", "ctl_increment", "publish") is None
        assert conn.execute("""
            SELECT publish_ref, published_at FROM ctl.refresh_run WHERE generation = %s
        """, (second[5],)).fetchone() == (None, None)

    result = {
        "python": sys.version.split()[0], "worker_network_namespace": worker_ns,
        "system_identifier": first[3], "source_config_sha256": first[0],
        "model_config_sha256": first[1], "input_version": first[2], "source": SOURCE, "table": TABLE,
        "initial_generation": first[5], "incremental_generation": second[5],
        "initial_snapshot": first[8], "incremental_snapshot": second[8],
        "initial_watermark": first[10], "incremental_watermark": second[10],
        "overlap_seconds": second[11], "incremental_added_rows": second[13],
        "initial_refs": first_refs, "incremental_refs": second_refs,
        "capture_atomic_xmin": [first[14], second[14]], "publish_atomic_xmin": one[6],
        "increment_candidate_days": candidate[3], "initial_gold": first_gold,
        "increment_candidate_gold": [[DAY, 2, 18]], "changed_source_rejected": True,
        "rollback_at_mart_write": True, "previous_publication_preserved": True,
        "committed_capture_preserved": True,
    }
    body = json.dumps(result, indent=2, sort_keys=True, default=str)
    print(body, flush=True)
    (ROOT / "verification.json").write_text(body + "\n")


if __name__ == "__main__":
    verify()
