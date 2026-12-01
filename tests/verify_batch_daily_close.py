"""Verify the daily DAG and its private PostgreSQL/Iceberg effects."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
import json
import os
from pathlib import Path
from unittest.mock import patch

from airflow.models.xcom import XComModel
from airflow.serialization.encoders import coerce_to_core_timetable
from airflow.timetables.base import TimeRestriction
from airflow.utils.session import create_session
import psycopg
from sqlalchemy import select

from batch_daily_close import dag
from generalization import b2_capture
from generalization import b5_batch_runtime as binding
from generalization.b5_batch_backend import STAGES, _digest
from generalization.b5_batch_daily_close import DAILY_CLOSE_DDL, close_day, run_daily_close
from generalization.b5_batch_store import POSTGRES_STAGE_DDL, StageTransaction


def admin(endpoint, database):
    with endpoint.socket_host() as host:
        return psycopg.connect(host=host, port=binding.SOCKET_PORT, dbname=database,
                               user="fixture_admin", autocommit=True, connect_timeout=3)


def setup(endpoint):
    with admin(endpoint, "postgres") as conn:
        identity = conn.execute("""
            SELECT (pg_control_system()).system_identifier::text, inet_server_addr(),
                   current_setting('listen_addresses'), current_setting('data_directory')
        """).fetchone()
        assert identity == (endpoint.owner["system_identifier"], None, "", "/pg/data")
        conn.execute("CREATE DATABASE elp_b5_runtime")
    with admin(endpoint, binding.DATABASE) as conn:
        conn.execute("""
            CREATE ROLE b5_source_reader LOGIN;
            CREATE ROLE b5_stage_writer LOGIN;
            REVOKE ALL ON DATABASE elp_b5_runtime FROM PUBLIC;
            GRANT CONNECT ON DATABASE elp_b5_runtime TO b5_source_reader, b5_stage_writer;
            CREATE SCHEMA b2;
            CREATE TABLE b2.app_events (
                event_id text PRIMARY KEY, seq bigint UNIQUE NOT NULL,
                created_at timestamptz NOT NULL, payload text NOT NULL, data_origin text NOT NULL
            );
            GRANT USAGE ON SCHEMA b2 TO b5_source_reader;
            GRANT SELECT ON b2.app_events TO b5_source_reader;
            CREATE SCHEMA b5_fixture;
            CREATE TABLE b5_fixture.gold (
                event_day date PRIMARY KEY, event_count bigint NOT NULL CHECK (event_count > 0),
                amount_minor_sum bigint NOT NULL
            );
            CREATE TABLE b5_fixture.applied (event_id text PRIMARY KEY);
        """)
        conn.execute(POSTGRES_STAGE_DDL + DAILY_CLOSE_DDL)
        conn.execute("""
            GRANT USAGE ON SCHEMA b5_fixture TO b5_stage_writer;
            GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA b5_fixture TO b5_stage_writer;
        """)
        assert conn.execute("""
            SELECT has_table_privilege('b5_stage_writer', 'b2.app_events', 'SELECT'),
                   has_table_privilege('b5_source_reader', 'b2.app_events', 'INSERT'),
                   has_schema_privilege('b5_source_reader', 'b5_fixture', 'USAGE')
        """).fetchone() == (False, False, False)
    with endpoint.connect(binding.READER) as reader:
        assert reader.execute("SHOW transaction_read_only").fetchone() == ("on",)
    with b2_capture.catalog(endpoint.root / "bronze") as catalog:
        catalog.create_namespace(b2_capture.NAMESPACE)
        catalog.create_table(b2_capture.LOG, b2_capture.LOG_SCHEMA)


def put(conn, key, seq, stamp, amount):
    conn.execute("INSERT INTO b2.app_events VALUES (%s, %s, %s, %s, 'replay')",
                 (key, seq, datetime.fromisoformat(stamp), json.dumps({"amount_minor": amount})))


def state(conn):
    tx = StageTransaction(conn, postgres=True)
    return {
        **tx.published(),
        "daily": list(conn.execute("""
            SELECT utc_day::text, mismatch, ref, detail FROM b5_fixture.daily_comparison ORDER BY utc_day
        """)),
        "outbox": list(conn.execute("""
            SELECT utc_day::text, detail FROM b5_fixture.alert_outbox ORDER BY utc_day
        """)),
    }


def bronze_keys(endpoint):
    with b2_capture.catalog(endpoint.root / "bronze") as catalog:
        table = catalog.load_table(b2_capture.LOG)
        keys = sorted(table.scan(selected_fields=("event_id",)).to_arrow()["event_id"].to_pylist())
        return keys


def context(interval, run_id):
    return {"dag_id": dag.dag_id, "run_id": run_id,
            "data_interval_start": interval.start, "data_interval_end": interval.end}


def run_dag(interval):
    run = dag.test(logical_date=interval.end, run_after=interval.end)
    assert (run.data_interval_start, run.data_interval_end) == (interval.start, interval.end)
    assert run.state == "success"
    with create_session() as session:
        row = session.scalars(select(XComModel).where(
            XComModel.dag_id == dag.dag_id, XComModel.run_id == run.run_id, XComModel.key == "return_value",
        )).one()
        assert row.task_id == "reconcile_and_close"
        return XComModel.deserialize_value(row)


def close(interval, name):
    return run_daily_close(**context(interval, name))


def refresh(runtime, run_id, stage, previous=None):
    start = datetime(2026, 12, 1, 23, 40, tzinfo=UTC)
    return runtime.run_stage(stage, dag_id="batch_refresh", run_id=run_id, previous=previous,
                             data_interval_start=start, data_interval_end=start + timedelta(minutes=10))


def run_refresh(runtime, run_id, *, stop_at="publish"):
    value = None
    for stage in STAGES:
        value = refresh(runtime, run_id, stage, value)
        if stage == stop_at:
            return value
    raise ValueError(f"unknown refresh stage: {stop_at}")


def expect_error(error, message, call):
    try:
        call()
    except error as exc:
        assert message in str(exc), str(exc)
    else:
        raise AssertionError(f"expected {error.__name__}: {message}")


def rollback_after_outbox(observer, before, interval, run_id):
    execute = StageTransaction.execute

    def fail(tx, sql, params=()):
        result = execute(tx, sql, params)
        if sql.startswith("INSERT INTO {table}alert_outbox"):
            assert state(observer) == before
            raise RuntimeError("injected daily rollback")
        return result

    with patch.object(StageTransaction, "execute", fail):
        expect_error(RuntimeError, "injected daily rollback", lambda: close(interval, run_id))


def verify(endpoint):
    assert dag.dag_id == "batch_daily_close" and dag.task_ids == ["reconcile_and_close"]
    assert dag.max_active_runs == 1 and dag.is_paused_upon_creation and not dag.catchup
    timetable = coerce_to_core_timetable(dag.timetable)
    intervals = []
    for _ in range(5):
        last = intervals[-1] if intervals else None
        info = timetable.next_dagrun_info(
            last_automated_data_interval=last,
            restriction=TimeRestriction(dag.start_date, dag.end_date, catchup=True),
        )
        interval = info.data_interval
        assert interval.end - interval.start == timedelta(days=1)
        assert interval.start.hour == 0 and interval.start.utcoffset() == timedelta(0)
        assert info.run_after == interval.end and (last is None or last.end == interval.start)
        intervals.append(interval)
    clean, late, drift, recovered_after_refresh, rejected = intervals

    runtime = binding.make_runtime()
    with admin(endpoint, binding.DATABASE) as producer, endpoint.connect(binding.WRITER) as observer:
        put(producer, "base", 1, "2026-12-01T20:00:00+00:00", 50)
        put(producer, "watermark", 2, "2026-12-01T23:30:00+00:00", 100)
        run_refresh(runtime, "seed_refresh")
        seed = state(observer)
        clean_ref = run_dag(clean)
        first = state(observer)
        assert first["gold"] == [["2026-12-01", 2, 150]] and first["version"] == seed["version"]
        assert first["outbox"] == [] and first["daily"][0][:3] == ("2026-12-01", False, clean_ref["ref"])
        assert close(clean, "another_run_for_same_day") == clean_ref and state(observer) == first

        put(producer, "missed_previous_day", 3, "2026-11-30T23:59:59.123456+00:00", 5)
        put(producer, "missed_same_day", 4, "2026-12-01T19:00:00+00:00", 10)
        keys = ["base", "missed_previous_day", "missed_same_day", "watermark"]
        stale = refresh(runtime, "stale_refresh", "extract")
        rollback_after_outbox(observer, first, late, "first_attempt")
        assert state(observer) == first and bronze_keys(endpoint) == keys
        expect_error(RuntimeError, "stale Bronze extract",
                     lambda: refresh(runtime, "stale_refresh", "commit_bronze", stale))
        late_ref = run_dag(late)
        repaired = state(observer)
        expected = [["2026-11-30", 1, 5], ["2026-12-01", 3, 160]]
        assert repaired["gold"] == expected and repaired["applied"] == keys
        assert repaired["version"] == late_ref["ref"]
        assert repaired["daily"][1][3]["missing_keys"] == keys[1:3]
        assert repaired["outbox"][0][1] == {"ref": late_ref["ref"], **repaired["daily"][1][3]}
        assert close(late, "explicit_replay") == late_ref and state(observer) == repaired

        staged = run_refresh(runtime, "stale_publish", stop_at="check_quality")
        assert staged["passed"] is True
        producer.execute("UPDATE b5_fixture.gold SET amount_minor_sum = -1 WHERE event_day = '2026-12-01'")
        producer.execute("INSERT INTO b5_fixture.gold VALUES ('2026-11-29', 1, 999)")
        drift_ref = close(drift, "gold_drift")
        fixed = state(observer)
        assert fixed["gold"] == expected and fixed["applied"] == keys
        assert fixed["daily"][2][3]["missing_keys"] == [] and fixed["daily"][2][3]["unapplied_keys"] == []
        assert fixed["daily"][2][3]["incremental"][0] == ["2026-11-29", 1, 999]
        assert fixed["version"] == fixed["outbox"][1][1]["ref"] == drift_ref["ref"]

        expect_error(RuntimeError, "B5 publication base changed",
                     lambda: refresh(runtime, "stale_publish", "publish", staged))
        assert state(observer) == fixed

        put(producer, "late_then_applied", 5, "2026-11-30T00:00:00+00:00", 25)
        rollback_after_outbox(observer, fixed, recovered_after_refresh, "second_aborted_attempt")
        assert state(observer) == fixed
        run_refresh(runtime, "applied_between_attempts")
        refreshed = state(observer)
        close(recovered_after_refresh, "recovered_after_refresh")
        final = state(observer)
        assert final["gold"] == refreshed["gold"] == [["2026-11-30", 2, 30], ["2026-12-01", 3, 160]]
        assert final["applied"] == bronze_keys(endpoint)
        assert final["daily"][3][3]["missing_keys"] == ["late_then_applied"]
        assert final["daily"][3][3]["unapplied_keys"] == []
        assert final["daily"][3][3]["incremental"] == final["daily"][3][3]["full"]

        aggregate = runtime.aggregate

        def wrong_candidate(*args):
            candidate = aggregate(*args)
            day, count, total = candidate.rows[0]
            return replace(candidate, rows=((day, count, total + 1), *candidate.rows[1:]))

        with patch.object(runtime, "aggregate", wrong_candidate):
            expect_error(ValueError, "differs from independent source totals",
                         lambda: close_day(runtime, **context(rejected, "quality_fail")))
        short_interval = context(rejected, "invalid_interval")
        short_interval["data_interval_end"] -= timedelta(minutes=1)
        expect_error(ValueError, "full UTC day", lambda: close_day(runtime, **short_interval))
        assert state(observer) == final
        producer.execute("DELETE FROM b2.app_events WHERE event_id = 'base'")
        expect_error(ValueError, "keys absent from the insert-only source",
                     lambda: close(rejected, "source_delete"))
        assert state(observer) == final and bronze_keys(endpoint) == final["applied"]
        for _, _, ref, detail in final["daily"]:
            assert ref == _digest(detail)
        assert len(final["daily"]) == 4 and len(final["outbox"]) == 3
        return {
            **final, "airflow_xcom": [clean_ref, late_ref],
            "checks": [
                "same_date_replay", "rollback_after_outbox_insert", "stale_refresh_extract_rejected",
                "stale_refresh_publish_rejected", "recovery_retained_after_refresh",
                "independent_total_mismatch_rejected", "invalid_interval_rejected",
                "source_deletion_rejected",
            ],
        }


if __name__ == "__main__":
    root = Path(os.environ[binding.ROOT_ENV])
    endpoint = binding.PrivatePostgres(root)
    assert os.readlink("/proc/self/ns/net") not in {
        endpoint.owner["host_network_namespace"], endpoint.owner["network_namespace"],
    }
    setup(endpoint)
    result = verify(endpoint)
    (root / "verification.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print("PASS daily DAG, source recovery, full comparison, rollback, refresh interleave and outbox")
