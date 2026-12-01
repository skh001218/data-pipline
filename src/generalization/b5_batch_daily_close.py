"""Daily source reconciliation for the bounded B5 insert-only mart."""

from contextlib import ExitStack
from datetime import UTC, timedelta

from . import b2_capture
from .b5_batch_backend import MART, _digest, _instant, _json
from .b5_batch_capture import _capture_lock, _head, _rows


DAG_ID = "batch_daily_close"
DAILY_CLOSE_DDL = """
CREATE TABLE b5_fixture.daily_comparison (
    utc_day date PRIMARY KEY, mismatch boolean NOT NULL,
    ref text UNIQUE NOT NULL, detail jsonb NOT NULL
);
CREATE TABLE b5_fixture.alert_outbox (
    utc_day date PRIMARY KEY REFERENCES b5_fixture.daily_comparison,
    detail jsonb NOT NULL
);
"""
SOURCE_GOLD = """
SELECT (created_at AT TIME ZONE 'UTC')::date::text,
       count(*), sum((payload::jsonb->>'amount_minor')::bigint)::bigint
FROM b2.app_events GROUP BY 1 ORDER BY 1
"""


def _close_day(start, end):
    for value in (start, end):
        if _instant(value) is None:
            raise ValueError("daily close requires a full UTC day")
    start, end = start.astimezone(UTC), end.astimezone(UTC)
    if start != start.replace(hour=0, minute=0, second=0, microsecond=0) or end - start != timedelta(days=1):
        raise ValueError("daily close requires a full UTC day")
    return start.date().isoformat()


def _reconcile(refresh, table, source, source_keys, baseline, capture_id):
    config_hash = refresh.config_sha256
    baseline_keys = {row["event_id"] for row in baseline}
    if not baseline_keys <= source_keys:
        raise ValueError("Bronze has keys absent from the insert-only source")

    # This is the B2 reconcile mode's implementation. Its caller already owns
    # capture.lock, so it can use the same Iceberg table for all readbacks.
    repair = b2_capture.incremental(source, table, config_hash, capture_id, None, reconcile=True)
    rows = _rows(table, config_hash)
    if ({row["event_id"] for row in rows} != source_keys or repair["seen"] != len(source_keys)
            or repair["added"] != len(source_keys - baseline_keys)):
        raise RuntimeError("daily Bronze repair differs from source keys")

    # Iceberg survives a PostgreSQL rollback. Keep the original recovered keys
    # on retry, including when a refresh has since applied them to Gold.
    recovered = sorted(row["event_id"] for row in rows if row["capture_run_id"] == capture_id)
    return {"head": _head(table), "rows": rows}, recovered


def close_day(refresh, *, dag_id, run_id, data_interval_start, data_interval_end):
    if dag_id != DAG_ID or not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("invalid B5 daily close run")
    day = _close_day(data_interval_start, data_interval_end)
    capture = refresh.capture
    capture_id = _digest([DAG_ID, MART, day, refresh.config_sha256])

    with ExitStack() as bronze_lock, refresh.store.transaction() as tx:
        saved = tx.execute(
            "SELECT ref, detail FROM {table}daily_comparison WHERE utc_day = ?", (day,),
        ).fetchone()
        if saved is not None:
            ref, detail = saved
            if detail["input_version"] != refresh.input_version or _digest(detail) != ref:
                raise ValueError("B5 daily comparison binding mismatch")
            return {"ref": ref}

        # The store locks refresh_head first, matching the refresh lock order.
        # Hold the Bronze writer lock through the PostgreSQL commit.
        bronze_lock.enter_context(_capture_lock(capture.bronze_root))
        tx.lock_targets()
        published = tx.published()
        with b2_capture.catalog(capture.bronze_root) as catalog, capture.source() as source, source.transaction():
            source.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            source.execute("SET LOCAL statement_timeout = '120s'")
            table = catalog.load_table(b2_capture.LOG)
            baseline = _rows(table, refresh.config_sha256)
            source_keys = {key for key, in source.execute("SELECT event_id FROM b2.app_events")}
            if not set(published["applied"]) <= {row["event_id"] for row in baseline}:
                raise ValueError("B5 applied keys differ from Bronze")
            full = [list(row) for row in source.execute(SOURCE_GOLD)]
            bronze, recovered = _reconcile(refresh, table, source, source_keys, baseline, capture_id)

        silver = refresh._silver(bronze)
        candidate = refresh.aggregate(refresh.config, MART, tuple(map(tuple, silver["events"])))
        if candidate.status != "ready_offline":
            raise ValueError(candidate.reason)
        if [list(row) for row in candidate.rows] != full:
            raise ValueError("B5 recomputed Gold differs from independent source totals")

        impact = refresh._impact(published, silver)
        mismatch = bool(recovered or impact["pending"] or published["gold"] != full)
        detail = {
            "utc_day": day, "run_id": run_id, "input_version": refresh.input_version,
            "bronze": bronze["head"], "source_key_count": len(source_keys),
            "missing_keys": recovered, "unapplied_keys": impact["pending"],
            "base_version": published["version"], "incremental": published["gold"],
            "full": full, "mismatch": mismatch,
        }
        ref = _digest(detail)
        tx.execute(
            "INSERT INTO {table}daily_comparison (utc_day, mismatch, ref, detail) VALUES (?, ?, ?, ?::jsonb)",
            (day, mismatch, ref, _json(detail)),
        )
        if mismatch:
            if refresh.approval is not None:
                refresh.approval()
            tx.publish(ref, [row[0] for row in published["gold"]], full, impact["pending"])
            tx.execute(
                "INSERT INTO {table}alert_outbox (utc_day, detail) VALUES (?, ?::jsonb)",
                (day, _json({"ref": ref, **detail})),
            )
        return {"ref": ref}


def run_daily_close(**context):
    from .b5_batch_runtime import make_runtime

    return close_day(make_runtime(daily=True), **context)
