"""New AC-B04 checkpoint checks on an owned PostgreSQL and Iceberg fixture."""

from contextlib import closing
from datetime import UTC, datetime, timedelta
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import time

from generalization import b2_cdc_ctl as ctl
from generalization import b2_demo as demo
from generalization.b5_batch_ctl import CTL_DDL
from generalization.b5_batch_store import POSTGRES_STAGE_DDL
from generalization.b5_data_model import SILVER_DDL
from verify_b2_demo import insert, owned_container, provision, record, scan


BASE_TIME = datetime(2026, 1, 1, tzinfo=UTC)
BOOTSTRAP_ORDER = "original-order"
SIMULATED_ORDER = "simulated-order"


def worker(root, generation, *, fail=None, warn=ctl.WAL_WARN_BYTES):
    # Fail in fresh processes. No fault switch is exposed by the CDC CLI.
    script = """
import os, sys
from unittest.mock import patch
from generalization import b2_cdc_ctl as ctl
phase = sys.argv.pop(1)
if phase in {'before_commit', 'after_commit'}:
    commit = ctl.pgoutput.commit_rows
    def inject(table, schema, rows, keys, config, _):
        return commit(table, schema, rows, keys, config, phase)
    with patch.object(ctl.pgoutput, 'commit_rows', inject):
        ctl.main()
elif phase == 'before_ctl_commit':
    save = ctl._save
    def inject(*args):
        save(*args)
        os._exit(24)
    with patch.object(ctl, '_save', inject):
        ctl.main()
elif phase == 'before_slot_ack':
    with patch.object(ctl, '_ack', side_effect=lambda *_: os._exit(25)):
        ctl.main()
else:
    ctl.main()
"""
    argv = [sys.executable, "-B", "-c", script, fail or "normal", str(root), generation,
            "--wal-warn-bytes", str(warn)]
    result = subprocess.run(argv, capture_output=True, text=True, timeout=30, check=False)
    if result.returncode and not fail:
        raise RuntimeError(result.stderr)
    return (json.loads(result.stdout) if result.returncode == 0 else result.returncode), result.stderr


def emit(conn, op, order):
    conn.execute(
        "SELECT pg_logical_emit_message(true, 'elp_b2_origin', %s)",
        (json.dumps(dict(op=op, order_id=order, data_origin="simulated_change")),),
    )


def checkpoint(conn):
    row = conn.execute("""
        SELECT p.binding_id, p.scope, p.generation, r.from_lsn::text, r.confirmed_lsn::text,
               r.bronze_snapshot_id, r.summary
        FROM ctl.cdc_capture_position p JOIN ctl.cdc_capture_run r USING (binding_id, generation)
    """).fetchone()
    binding, scope, generation, start, end, snap, result = row
    assert (scope["source_id"], scope["source_table"]) == (ctl.SOURCE, ctl.TABLE)
    return dict(binding_id=binding, scope=scope, generation=generation, from_lsn=start,
                confirmed_lsn=end, snapshot_id=snap, counts=result)


def order(conn, key, paid_at, origin):
    insert(conn, "orders", key, dict(customer_id="synthetic-customer", paid_at=paid_at,
                                     is_cancel_invoice=False), origin, BASE_TIME)


def changes(root):
    rows = scan(root, demo.ORDER_LOG)
    return sorted((r for r in rows if r["op"] != "SNAPSHOT"),
                  key=lambda row: (ctl.pgoutput.lsn_int(row["end_lsn"]), row["ordinal"]))


def read_oracle(row):
    def paid(image):
        return datetime.fromisoformat(json.loads(image)["paid_at"]) if image else None

    return row["op"], row["order_id"], paid(row["before"]), paid(row["after"])


def verify(conn, root, system_id):
    conn.execute("CREATE ROLE b5_stage_writer")
    conn.execute("CREATE SCHEMA b5_fixture")
    conn.execute(POSTGRES_STAGE_DDL)
    conn.execute(SILVER_DDL)
    conn.execute(CTL_DDL)
    conn.execute(ctl.CDC_CTL_DDL)
    order(conn, BOOTSTRAP_ORDER, BASE_TIME, "real")
    conn.execute("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", (demo.SLOT,))
    bootstrap = demo.capture(root, "bootstrap", "snapshot-seed")
    assert bootstrap["added"] == 1
    initial, _ = worker(root, "capture-initial")
    first = checkpoint(conn)
    start = ctl.pgoutput.confirmed(conn, demo.SLOT)
    assert initial["seen"] == initial["added"] == 0
    assert first["confirmed_lsn"] == first["from_lsn"] == start
    assert first["snapshot_id"] == bootstrap["snapshot_id"]
    assert first["scope"]["system_identifier"] == system_id
    assert first["scope"]["slot"] == demo.SLOT
    assert first["scope"]["bootstrap_lsn"] == start

    added_at, updated_at = BASE_TIME + timedelta(minutes=1), BASE_TIME + timedelta(minutes=2)
    with conn.transaction():
        emit(conn, "INSERT", SIMULATED_ORDER)
        order(conn, SIMULATED_ORDER, added_at, "simulated_change")
        emit(conn, "UPDATE", BOOTSTRAP_ORDER)
        conn.execute("UPDATE b2_demo.orders SET paid_at=%s, data_origin='simulated_change' WHERE order_id=%s",
                     (updated_at, BOOTSTRAP_ORDER))

    failures = {}
    for phase, code, durable_rows in (
        ("before_commit", 22, 0), ("after_commit", 23, 2), ("before_ctl_commit", 24, 2),
    ):
        status, output = worker(root, "capture-correction", fail=phase, warn=1)
        assert status == code, output
        assert "CDC WAL threshold or retention risk" in output
        assert checkpoint(conn) == first and ctl.pgoutput.confirmed(conn, demo.SLOT) == start
        assert len(changes(root)) == durable_rows
        assert conn.execute("SELECT count(*) FROM ctl.cdc_capture_run").fetchone() == (1,)
        failures[phase] = dict(exit=status, ctl_lsn=start, slot_lsn=start,
                               durable_changes=durable_rows, wal_warning=True)

    conn.execute("ALTER PUBLICATION elp_b2_demo_orders SET (publish = 'insert,update')")
    rc, error = worker(root, "capture-correction", fail="negative-case")
    assert rc == 1 and "CDC publication or replica identity changed" in error
    assert checkpoint(conn) == first and ctl.pgoutput.confirmed(conn, demo.SLOT) == start
    conn.execute("ALTER PUBLICATION elp_b2_demo_orders SET (publish = 'insert,update,delete')")

    # Altering the existing binding must stop the next reader before any ACK.
    conn.execute("UPDATE ctl.cdc_capture_position SET scope = scope || %s::jsonb",
                 (json.dumps({"source_config_sha256": "0" * 64}),))
    rc, error = worker(root, "capture-correction", fail="negative-case")
    assert rc == 1 and "CDC ctl source binding changed" in error
    assert ctl.pgoutput.confirmed(conn, demo.SLOT) == start and len(changes(root)) == 2
    conn.execute("UPDATE ctl.cdc_capture_position SET scope = %s::jsonb", (json.dumps(first["scope"]),))

    correction, output = worker(root, "capture-correction", warn=1)
    corrected = checkpoint(conn)
    assert "CDC WAL threshold or retention risk" in output
    assert (correction["seen"], correction["added"], correction["redelivered"]) == (2, 0, 2)
    assert corrected["generation"] == "capture-correction" and corrected["from_lsn"] == start
    assert corrected["confirmed_lsn"] == correction["confirmed_lsn"] != start
    assert corrected["snapshot_id"] == correction["snapshot_id"]
    assert corrected["binding_id"] == first["binding_id"] and corrected["scope"] == first["scope"]
    assert all(row["config_sha256"] == first["scope"]["source_config_sha256"] for row in changes(root))

    with conn.transaction():
        emit(conn, "DELETE", BOOTSTRAP_ORDER)
        conn.execute("DELETE FROM b2_demo.orders WHERE order_id=%s", (BOOTSTRAP_ORDER,))
    status, output = worker(root, "capture-delete", fail="before_slot_ack")
    assert status == 25, output
    pending = checkpoint(conn)
    assert pending["generation"] == "capture-delete"
    assert pending["from_lsn"] == corrected["confirmed_lsn"]
    assert pending["confirmed_lsn"] != pending["from_lsn"] == ctl.pgoutput.confirmed(conn, demo.SLOT)
    assert len(changes(root)) == 3
    failures["before_slot_ack"] = dict(exit=status, ctl_lsn=pending["confirmed_lsn"],
                                      slot_lsn=pending["from_lsn"], durable_changes=3)
    stale_rc, stale_error = worker(root, "capture-correction", fail="negative-case")
    assert stale_rc == 1 and "CDC generation is older" in stale_error
    assert checkpoint(conn) == pending and ctl.pgoutput.confirmed(conn, demo.SLOT) == pending["from_lsn"]

    resumed, _ = worker(root, "capture-delete")
    assert resumed["reused_receipt"] and resumed["recovered_slot_ack"]
    assert resumed["confirmed_lsn"] == pending["confirmed_lsn"]
    empty, _ = worker(root, "capture-reopen")
    assert empty["seen"] == empty["added"] == empty["redelivered"] == 0
    assert checkpoint(conn) == pending and empty["confirmed_lsn"] == pending["confirmed_lsn"]
    assert empty["checkpoint_generation"] == "capture-delete" and not empty["reused_receipt"]
    assert conn.execute("SELECT count(*) FROM ctl.cdc_capture_run").fetchone() == (3,)

    bronze = changes(root)
    expected = [("INSERT", SIMULATED_ORDER, None, added_at),
                ("UPDATE", BOOTSTRAP_ORDER, BASE_TIME, updated_at),
                ("DELETE", BOOTSTRAP_ORDER, updated_at, None)]
    assert list(map(read_oracle, bronze)) == expected
    assert [(r["op"], r["ordinal"]) for r in bronze] == [("INSERT", 1), ("UPDATE", 2), ("DELETE", 1)]
    assert bronze[0]["end_lsn"] == bronze[1]["end_lsn"] == corrected["confirmed_lsn"]
    assert bronze[2]["end_lsn"] == pending["confirmed_lsn"]
    stored = scan(root, demo.ORDER_LOG)
    assert len(stored) == 4 == len({(r["end_lsn"], r["ordinal"]) for r in stored})
    assert dict(conn.execute("SELECT order_id, paid_at FROM b2_demo.orders")) == {SIMULATED_ORDER: added_at}
    assert not conn.execute("SELECT 1 FROM ctl.capture_run").fetchall()
    return dict(initial=initial, bootstrap_checkpoint=first, correction=correction,
                corrected_checkpoint=corrected, pending_checkpoint=pending, resumed=resumed, reopened=empty,
                failures=failures, config_mismatch_rejected=True, publication_mismatch_rejected=True,
                stale_generation_rejected=True,
                operations=[r["op"] for r in bronze], missing=0, duplicate=0, extra=0,
                incremental_ctl_rows=0)


def main():
    root = Path(sys.argv[1]).absolute()
    output = Path(sys.argv[2]).absolute()
    assert root == root.resolve() and len(os.fsencode(root / "s/.s.PGSQL.5432")) < 108
    os.umask(0o077)
    root.mkdir()
    for path in ("s", "iceberg", "pg"):
        (root / path).mkdir()
    (root / "pg").chmod(0o755)
    token, password = secrets.token_hex(8), secrets.token_hex(24)
    cid = owned_container(root, token, password)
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
        with closing(demo.connect(root, "postgres", password, read_only=False)) as admin:
            access = provision(admin, owner)
            record(root / "access.json", access)
            proof = verify(admin, root, access["system_id"])
            proof.update(container=cid, system_id=access["system_id"], network="none", published_ports=0,
                         server_version=admin.info.server_version, python=sys.version.split()[0])
        record(output / "python-verification.json", proof)
    finally:
        # Stop the owned server before removing its private bind-mounted files.
        try:
            demo.docker("stop", "-t", "5", cid)
        finally:
            demo.docker("rm", "-f", cid)
        socket_absent = not any((root / "s").iterdir())
        cleanup_name = f"elp-v216-b2-clean-{token}"
        if (root / "pg/b2data").exists():
            demo.docker("run", "--rm", "--name", cleanup_name, "--pull", "never",
                        "--network", "none", "--read-only", "--cap-drop", "ALL",
                        "--cap-add", "DAC_OVERRIDE", "--entrypoint", "/bin/rm",
                        "--mount", f"type=bind,source={root / 'pg'},target=/pg",
                        demo.IMAGE, "-rf", "/pg/b2data")
        shutil.rmtree(root)
        server = demo.docker("container", "ls", "-aq", "--filter", f"id={cid}")
        cleanup = demo.docker("container", "ls", "-aq", "--filter", f"name=^/{cleanup_name}$")
        runtime_absent = not root.exists()
        record(output / "cleanup.json", dict(container=cid, container_absent=not server,
                                             cleanup_container_absent=not cleanup,
                                             socket_and_lock_absent_before_removal=socket_absent,
                                             runtime_absent=runtime_absent))
        assert not server and not cleanup and socket_absent and runtime_absent



if __name__ == "__main__":
    main()
