"""Opt-in ctl checkpoint for the owned B2.demo Retail orders slot."""

import argparse
from contextlib import closing
import fcntl
from hashlib import sha256
import json
import logging
import os
from pathlib import Path
import re
from uuid import UUID

from psycopg.types.json import Jsonb
from pyiceberg.expressions import EqualTo

from . import b2_capture as pgoutput, b2_demo as demo


SOURCE = demo.SOURCES["orders"]
TABLE = f"{demo.SCHEMA}.orders"
ROLE = demo.ROLES["cdc"]
WAL_WARN_BYTES = 2 * 1024**3
LOG = logging.getLogger(__name__)

# Additive to the parent's ctl schema. Install as the isolated database owner.
CDC_CTL_DDL = """
CREATE TABLE ctl.cdc_capture_run (
    binding_id text NOT NULL,
    generation text NOT NULL,
    from_lsn pg_lsn NOT NULL,
    confirmed_lsn pg_lsn NOT NULL CHECK (confirmed_lsn >= from_lsn),
    bronze_snapshot_id bigint NOT NULL,
    summary jsonb NOT NULL,
    committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (binding_id, generation)
);
CREATE TABLE ctl.cdc_capture_position (
    source_id text NOT NULL,
    source_table text NOT NULL,
    binding_id text NOT NULL,
    scope jsonb NOT NULL,
    generation text NOT NULL,
    PRIMARY KEY (source_id, source_table),
    FOREIGN KEY (binding_id, generation) REFERENCES ctl.cdc_capture_run
);
GRANT USAGE ON SCHEMA ctl TO b2_demo_cdc;
GRANT SELECT, INSERT ON ctl.cdc_capture_run, ctl.cdc_capture_position TO b2_demo_cdc;
GRANT UPDATE (generation) ON ctl.cdc_capture_position TO b2_demo_cdc;
"""


def _config(system_id):
    # Same source settings as the B2.demo bootstrap.
    return sha256(pgoutput.canonical({
        "source": system_id, "database": demo.DATABASE, "schema": demo.SCHEMA,
        "tables": demo.SOURCES, "overlap_seconds": int(demo.OVERLAP.total_seconds()),
        "slot": demo.SLOT, "events_from": demo.EVENTS_FROM,
    }).encode()).hexdigest()


def _wal(conn, generation, warn_bytes):
    confirmed, restart, status, active, lag, retained = conn.execute("""
        SELECT confirmed_flush_lsn::text, restart_lsn::text, wal_status, active,
               pg_wal_lsn_diff(pg_current_wal_flush_lsn(), confirmed_flush_lsn)::bigint,
               pg_wal_lsn_diff(pg_current_wal_insert_lsn(), restart_lsn)::bigint
        FROM pg_replication_slots WHERE slot_name = %s
    """, (demo.SLOT,)).fetchone()
    metrics = dict(confirmed_lsn=confirmed, restart_lsn=restart, wal_status=status,
                   lag_bytes=lag, retained_wal_bytes=retained)
    LOG.info("slot=%s generation=%s %s", demo.SLOT, generation, json.dumps(metrics))
    if status in {"unreserved", "lost"} or any(
        value is not None and value >= warn_bytes for value in (lag, retained)
    ):
        LOG.warning("CDC WAL threshold or retention risk slot=%s generation=%s %s",
                    demo.SLOT, generation, json.dumps(metrics))
    pgoutput.require(status in {"reserved", "extended"} and not active
                     and all(value is not None and value >= 0 for value in (lag, retained)),
                     "CDC slot unavailable or WAL no longer retained")
    return metrics


def _relation_oid(conn):
    settings = conn.execute("""
        SELECT t.schemaname, t.tablename, t.attnames, t.rowfilter,
               p.pubinsert, p.pubupdate, p.pubdelete, p.pubtruncate, p.puballtables, p.pubviaroot,
               c.relreplident, c.oid
        FROM pg_publication p JOIN pg_publication_tables t USING (pubname)
        JOIN pg_namespace n ON n.nspname = t.schemaname
        JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = t.tablename
        WHERE p.pubname = %s
    """, (demo.SLOT,)).fetchone()
    pgoutput.require(settings is not None and settings[:-1] == (
        demo.SCHEMA, "orders", list(demo.ORDER_COLUMNS), None,
        True, True, True, False, False, False, "f",
    ), "CDC publication or replica identity changed")
    return settings[-1]


def _scope(table, oid, system_id):
    config = _config(system_id)
    fields = ("end_lsn", "source_id", "source_table", "config_sha256", "capture_path")
    baseline = table.scan(row_filter=EqualTo("op", "SNAPSHOT"), selected_fields=fields)
    signatures = {tuple(row[field] for field in fields) for row in baseline.to_arrow().to_pylist()}
    pgoutput.require(len(signatures) == 1, "CDC requires one durable B2.demo bootstrap")
    start, source, relation, stored_config, method = signatures.pop()
    pgoutput.require((source, relation, stored_config, method) == (SOURCE, TABLE, config, "cdc"),
                     "CDC bootstrap differs from the source configuration")
    return dict(source_id=SOURCE, source_table=TABLE, database=demo.DATABASE,
                system_identifier=system_id, source_config_sha256=config, relation_oid=oid,
                slot=demo.SLOT, bootstrap_lsn=start, bronze_uuid=str(table.metadata.table_uuid))


def _position(conn, *, lock=False):
    query = """
        SELECT p.binding_id, p.scope, p.generation, r.confirmed_lsn::text, r.bronze_snapshot_id,
               r.summary
        FROM ctl.cdc_capture_position p JOIN ctl.cdc_capture_run r USING (binding_id, generation)
        WHERE p.source_id = %s AND p.source_table = %s
    """
    if lock:
        query += " FOR UPDATE OF p"
    return conn.execute(query, (SOURCE, TABLE)).fetchone()


def _save(conn, scope, binding, generation, start, end, summary, *, move_position=True):
    conn.execute("""
        INSERT INTO ctl.cdc_capture_run
            (binding_id, generation, from_lsn, confirmed_lsn, bronze_snapshot_id, summary)
        VALUES (%s, %s, %s, %s, %s, %s)
    """, (binding, generation, start, end, summary["snapshot_id"], Jsonb(summary)))
    if not move_position:
        return
    conn.execute("""
        INSERT INTO ctl.cdc_capture_position (source_id, source_table, binding_id, scope, generation)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (source_id, source_table) DO UPDATE SET generation = EXCLUDED.generation
        WHERE ctl.cdc_capture_position.binding_id = EXCLUDED.binding_id
    """, (SOURCE, TABLE, binding, Jsonb(scope), generation))
    pgoutput.require(_position(conn)[:5] == (binding, scope, generation, end, summary["snapshot_id"]),
                     "CDC ctl checkpoint write differs")


def _ack(conn, end):
    advanced, = conn.execute("SELECT end_lsn::text FROM pg_replication_slot_advance(%s, %s)",
                             (demo.SLOT, end)).fetchone()
    pgoutput.require(advanced == end == pgoutput.confirmed(conn, demo.SLOT), "slot advance differs")


def _verify_snapshot(table, snapshot, end, config=None):
    # A crash can leave the slot behind the ctl receipt. The receipt's pinned
    # Iceberg snapshot must still be readable and contain the acknowledged end.
    fields = ("end_lsn", "source_id", "source_table", "config_sha256", "capture_path")
    rows = table.scan(snapshot_id=snapshot, row_filter=EqualTo("end_lsn", end),
                      selected_fields=fields if config is not None else ("end_lsn",)).to_arrow()
    pgoutput.require(rows.num_rows > 0, "CDC ctl LSN missing from pinned Bronze snapshot")
    if config is not None:
        pgoutput.require(all((row["source_id"], row["source_table"], row["config_sha256"],
                              row["capture_path"]) == (SOURCE, TABLE, config, "cdc")
                             for row in rows.to_pylist()), "CDC snapshot source binding changed")


def _require_bronze_head(table, snapshot_id):
    snapshot = table.current_snapshot()
    while snapshot is not None and snapshot.snapshot_id != snapshot_id:
        snapshot = table.snapshot_by_id(snapshot.parent_snapshot_id)
    pgoutput.require(snapshot is not None, "CDC ctl snapshot is outside the Bronze lineage")


def _capture(conn, table, system_id, generation, warn_bytes, *, approved=None):
    before = _wal(conn, generation, warn_bytes)
    oid = _relation_oid(conn)
    scope = _scope(table, oid, system_id)
    config = scope["source_config_sha256"]
    if approved is not None:
        pgoutput.require(all(scope[key] == value for key, value in approved.items()),
                         "CDC capture differs from the approved binding")
    binding = sha256(pgoutput.canonical(scope).encode()).hexdigest()
    start = scope["bootstrap_lsn"]
    current = _position(conn)
    end, old_generation, summary = start, None, None
    if current is not None:
        old_binding, old_scope, old_generation, end, snapshot, summary = current
        pgoutput.require((old_binding, old_scope) == (binding, scope), "CDC ctl source binding changed")
        _require_bronze_head(table, snapshot)
        if approved is not None:
            _verify_snapshot(table, snapshot, end, config)
    slot_lsn = before["confirmed_lsn"]
    pgoutput.require(pgoutput.lsn_int(start) <= pgoutput.lsn_int(slot_lsn) <= pgoutput.lsn_int(end),
                     "CDC slot is outside its durable checkpoint")

    result = summary if old_generation == generation else None
    if result is None:
        existing = conn.execute("""
            SELECT confirmed_lsn::text, bronze_snapshot_id, summary
            FROM ctl.cdc_capture_run WHERE binding_id = %s AND generation = %s
        """, (binding, generation)).fetchone()
        if existing is not None:
            # An owned no-change run has its own receipt while the position stays put.
            pgoutput.require(approved is not None and current is not None
                             and existing[:2] == (end, snapshot)
                             and existing[2].get("unchanged_checkpoint_generation") == old_generation,
                             "CDC generation is older than the current checkpoint")
            result = existing[2]

    if approved is not None and result is not None:
        pgoutput.require(result.get("snapshot_id") == snapshot, "CDC receipt snapshot differs from ctl")

    # The B2.demo file lock spans readback, ctl commit, and slot ACK.
    recovered = slot_lsn != end
    if recovered:
        if approved is None:
            _verify_snapshot(table, snapshot, end)
        _ack(conn, end)
    checkpoint_generation = old_generation
    reused = result is not None
    if not reused:
        frames = pgoutput.peek(conn, demo.SLOT)
        rows, next_end = pgoutput.decode(
            frames, oid, config, generation, columns=demo.ORDER_COLUMNS, relation=demo.RELATION,
            row_metadata=lambda origin: demo.metadata("orders", "cdc", origin, config, generation),
        )
        pgoutput.require(next_end is None or pgoutput.lsn_int(next_end) > pgoutput.lsn_int(end),
                         "CDC decoded LSN did not advance")
        result = pgoutput.commit_rows(table, pgoutput.CDC_SCHEMA, rows,
                                      ("end_lsn", "ordinal"), config, None)
        move_position = current is None or next_end is not None
        if approved is not None:
            if not move_position:
                result = dict(result, snapshot_id=snapshot, unchanged_checkpoint_generation=old_generation)
            _verify_snapshot(table, result["snapshot_id"], next_end or end, config)
        if move_position or approved is not None:
            with conn.transaction():
                conn.execute("SET LOCAL synchronous_commit = on")
                pgoutput.require(_position(conn, lock=True) == current, "CDC ctl checkpoint changed")
                if move_position:
                    _save(conn, scope, binding, generation, end, next_end or end, result)
                else:
                    _save(conn, scope, binding, generation, end, end, result, move_position=False)
        if move_position:
            checkpoint_generation = generation
        if next_end is not None:
            _ack(conn, next_end)
            end = next_end

    after = _wal(conn, generation, warn_bytes)
    pgoutput.require(after["confirmed_lsn"] == end, "CDC slot and ctl differ at completion")
    return dict(result, binding_id=binding, generation=generation, confirmed_lsn=end,
                checkpoint_generation=checkpoint_generation, reused_receipt=reused,
                recovered_slot_ack=recovered, wal_before=before, wal_after=after)


def capture(root, generation, *, warn_bytes=WAL_WARN_BYTES, approved=None):
    """Run or retry a generation using an initialized private B2.demo root."""
    pgoutput.require(generation and warn_bytes > 0, "CDC requires a generation and positive WAL threshold")
    root = Path(root).absolute()
    access = demo.checked_target(root)
    location = root / "iceberg"
    with (location / "capture.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        with closing(demo.connect(root, ROLE, access["roles"][ROLE], read_only=False)) as conn:
            demo.check_session(conn, ROLE, access)
            table = demo.local_catalog(location).load_table(demo.ORDER_LOG)
            return _capture(conn, table, access["system_id"], generation, warn_bytes, approved=approved)


def collect_owned(settings, *, dag_id, run_id):
    """Capture the explicitly approved B2 binding and return its confirmed Bronze position."""
    config = json.loads(settings)
    keys = {"root", "source_id", "source_table", "source_config_sha256", "bronze_uuid"}
    pgoutput.require(isinstance(config, dict) and config.keys() == keys
                     and all(isinstance(value, str) and value for value in config.values()),
                     "Invalid owned CDC settings")
    root_text = config.pop("root")
    root = Path(root_text)
    pgoutput.require(root.is_absolute() and root_text == str(root)
                     and root.resolve(strict=True) == root
                     and dag_id == "batch_refresh" and isinstance(run_id, str) and run_id
                     and (config["source_id"], config["source_table"]) == (SOURCE, TABLE)
                     and re.fullmatch(r"[0-9a-f]{64}", config["source_config_sha256"])
                     and str(UUID(config["bronze_uuid"])) == config["bronze_uuid"]
                     and not any(key.startswith("PG") for key in os.environ),
                     "Invalid owned CDC target or run")
    generation = "airflow:" + sha256(pgoutput.canonical([dag_id, run_id]).encode()).hexdigest()
    capture_result = capture(root, generation, approved=config)
    return dict(config, binding_id=capture_result["binding_id"], generation=generation,
                checkpoint_generation=capture_result["checkpoint_generation"],
                confirmed_lsn=capture_result["confirmed_lsn"],
                bronze_snapshot_id=capture_result["snapshot_id"], reused_receipt=capture_result["reused_receipt"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("generation")
    parser.add_argument("--wal-warn-bytes", type=int, default=WAL_WARN_BYTES)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    print(json.dumps(capture(args.root, args.generation, warn_bytes=args.wal_warn_bytes)))


if __name__ == "__main__":
    main()
