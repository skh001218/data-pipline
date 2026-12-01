"""Daily reconciliation in the linked B5 PostgreSQL and Iceberg fixture."""

from contextlib import ExitStack

from . import b2_capture
from .b5_batch_backend import MART, _digest, _instant, _json
from .b5_batch_capture import _capture_lock, _decode, _head, _rows
from .b5_batch_ctl import make_linked_runtime
from .b5_batch_daily_close import DAG_ID, DAILY_CLOSE_DDL, SOURCE_GOLD, _close_day, _reconcile
from .b5_data_model import _continues


LINKED_DAILY_DDL = DAILY_CLOSE_DDL + """
GRANT SELECT, INSERT ON b5_fixture.daily_comparison, b5_fixture.alert_outbox TO b5_stage_writer;
"""


def _checkpoint(tx, table, head, live, capture_id):
    """Read the ctl base, allowing only this day's unreceipted Iceberg append."""
    found = tx.connection.execute("""
        SELECT r.bronze_head
        FROM ctl.capture_position p JOIN ctl.capture_run r USING (binding_id, generation)
        WHERE p.binding_id = %s
    """, (tx.binding,)).fetchone()
    base = found[0] if found else [head[0], None]
    if base == head:
        return base, live
    if base[0] != head[0]:
        raise ValueError("B5 daily Bronze table differs from ctl")
    baseline = []
    if base[1] is not None:
        if not _continues(table, head[1], base[1]):
            raise ValueError("B5 daily Bronze does not descend from ctl")
        stored = {row["event_id"]: row for row in table.scan(snapshot_id=base[1]).to_arrow().to_pylist()}
        baseline = [row for row in live if stored.get(row["event_id"]) == _decode(row)]
        if len(baseline) != len(stored):
            raise ValueError("B5 daily Bronze changed rows in the ctl checkpoint")
    original = {row["event_id"] for row in baseline}
    appended = [row for row in live if row["event_id"] not in original]
    if not appended or any(row["capture_run_id"] != capture_id for row in appended):
        raise ValueError("B5 daily Bronze has an unrelated unreceipted snapshot")
    return base, baseline


def _receipts(tx, context):
    parent = None

    def save(stage, payload):
        nonlocal parent
        record = {"context": context, "stage": stage, "parent": parent, "payload": payload}
        ref = _digest(record)
        tx.save(context["dag_id"], context["run_id"], stage, ref, _json(record))
        parent = ref
        return ref

    return save


def _replace(refresh, tx, context, extract, bronze, published, full, approval):
    save = _receipts(tx, context)
    save("extract", extract)
    save("commit_bronze", bronze)
    silver = refresh._stage_inputs(tx, context, bronze)
    save("refresh_silver", silver)

    impact = refresh._impact(published, silver)
    # Compare the entire B3 projection from staged Silver with the source snapshot.
    impact["days"] = sorted({row[0] for row in published["gold"] + full})
    save("compute_impact", impact)
    candidate = refresh._candidate(silver, impact)
    if candidate["status"] != "ready_offline" or candidate["rows"] != full:
        raise ValueError("B5 recomputed Gold differs from independent source totals")
    version = save("refresh_gold", candidate)
    save("check_quality", {"candidate_ref": version, "passed": True})
    if refresh.approval() != approval:
        raise ValueError("B5 daily approval changed during reconciliation")
    tx.publish(version, [row[0] for row in published["gold"]], full, impact["pending"])
    tx.execute("UPDATE {table}data_head SET silver_run_id = ? WHERE singleton = 1",
               (silver["silver_run"],))
    save("publish", {"version": version, "approval_sha256": approval})
    return version


def close_day(refresh, *, dag_id, run_id, data_interval_start, data_interval_end):
    if dag_id != DAG_ID or not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("invalid B5 daily close run")
    day = _close_day(data_interval_start, data_interval_end)
    context = {"dag_id": dag_id, "run_id": run_id, "start": _instant(data_interval_start),
               "end": _instant(data_interval_end), "input_version": refresh.input_version}
    capture = refresh.capture
    capture_id = _digest([DAG_ID, MART, day, refresh.input_version])

    # The head lock is shared with every refresh stage. Hold the Iceberg lock
    # through PostgreSQL commit and take the Gold/applied locks in the same order.
    with ExitStack() as locks, refresh.store.transaction() as tx:
        approval = refresh.approval()
        saved = tx.execute(
            "SELECT ref, detail FROM {table}daily_comparison WHERE utc_day = ?", (day,),
        ).fetchone()
        if saved is not None:
            ref, detail = saved
            if detail["input_version"] != refresh.input_version or _digest(detail) != ref:
                raise ValueError("B5 daily comparison binding mismatch")
            return {"ref": ref}

        locks.enter_context(_capture_lock(capture.bronze_root))
        tx.lock_targets()
        published = tx.published()
        with b2_capture.catalog(capture.bronze_root) as catalog, capture.source() as source, source.transaction():
            source.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            source.execute("SET LOCAL statement_timeout = '120s'")
            table = catalog.load_table(b2_capture.LOG)
            live = _rows(table, refresh.config_sha256)
            base, baseline = _checkpoint(tx, table, _head(table), live, capture_id)
            if not set(published["applied"]) <= {row["event_id"] for row in baseline}:
                raise ValueError("B5 applied keys differ from the ctl Bronze checkpoint")
            tx.require_capture_base({"base": base, "baseline": baseline, "proposal": live})
            source_keys = {key for key, in source.execute("SELECT event_id FROM b2.app_events")}
            full = [list(row) for row in source.execute(SOURCE_GOLD)]
            bronze, recovered = _reconcile(refresh, table, source, source_keys, live, capture_id)

        extract = {"base": base, "baseline": baseline, "proposal": bronze["rows"]}
        tx.require_capture_base(extract)
        projected = refresh._silver(bronze)
        impact = refresh._impact(published, projected)
        mismatch = bool(recovered or impact["pending"] or published["gold"] != full)
        version = published["version"]
        if mismatch:
            version = _replace(refresh, tx, context, extract, bronze, published, full, approval)
        else:
            candidate = refresh.aggregate(refresh.config, MART, tuple(map(tuple, projected["events"])))
            if candidate.status != "ready_offline" or [list(row) for row in candidate.rows] != full:
                raise ValueError("B5 recomputed Gold differs from independent source totals")

        detail = {
            "utc_day": day, "run_id": run_id, "input_version": refresh.input_version,
            "bronze": bronze["head"], "source_key_count": len(source_keys),
            "missing_keys": recovered, "unapplied_keys": impact["pending"],
            "base_version": published["version"], "published_version": version,
            "incremental": published["gold"], "full": full, "mismatch": mismatch,
        }
        ref = _digest(detail)
        tx.execute(
            "INSERT INTO {table}daily_comparison (utc_day, mismatch, ref, detail) VALUES (?, ?, ?, ?::jsonb)",
            (day, mismatch, ref, _json(detail)),
        )
        if mismatch:
            tx.execute(
                "INSERT INTO {table}alert_outbox (utc_day, detail) VALUES (?, ?::jsonb)",
                (day, _json({"ref": ref, **detail})),
            )
        return {"ref": ref}


def run_daily_close(**context):
    return close_day(make_linked_runtime(), **context)
