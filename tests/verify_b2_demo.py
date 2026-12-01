"""Verify the preserved P1 sample against a newly owned PostgreSQL and Iceberg."""
from contextlib import closing
from datetime import UTC, datetime, timedelta
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import secrets
import stat
import subprocess
import sys
import time
from unittest.mock import patch
from zoneinfo import ZoneInfo

from psycopg import sql
from psycopg.types.json import Jsonb

from generalization import b2_capture as donor
from generalization import b2_demo as demo


BASE_TIME = datetime(2026, 1, 1, tzinfo=UTC)
HERE = Path(__file__).resolve()


def record(path, evidence):
    with path.open("x") as f:
        json.dump(evidence, f, indent=2, default=str)
        f.write("\n")


def original_rows(p1):
    # Reuse only the pure, read-only source projections. Never call the P1 DB code.
    spec = importlib.util.spec_from_file_location("p1_original_reference", p1 / "load_demo.py")
    source = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(source)
    inventory = json.loads(source.INV.read_text())
    receipt = json.loads((p1 / "receipt.json").read_text())
    retail, retail_meta = source.retail_data(inventory)
    rees, rees_meta = source.rees_data(inventory)
    tables = dict(retail, products=rees["products"], categories=rees["categories"])
    assert set(tables) == set(demo.SOURCES)
    provenance = {}
    for name, rows in tables.items():
        proof = receipt["tables"][name]
        keys = source.TABLES[name][0]
        rows.sort(key=lambda row: tuple(row[key] for key in keys))
        checksum = source.sha256(source.canonical(rows)).hexdigest()
        assert (len(rows), checksum) == (proof["rows"], proof["file_projection_sha256"])
        assert checksum == proof["sql_readback_sha256"]
        provenance[name] = {"rows": len(rows), "p1_file_and_sql_sha256": checksum}

    paid = {}
    for row in tables["order_items"]:
        # Workbook date is a London wall time. Check repeated invoice observations agree.
        moment = row["invoice_date"].replace(tzinfo=ZoneInfo("Europe/London")).astimezone(UTC)
        assert paid.setdefault(row["order_id"], moment) == moment

    projected = {}
    for name, rows in tables.items():
        key = source.TABLES[name][0]
        projected[name] = {}
        for row in rows:
            rid = str(row[key[0]]) if len(key) == 1 else donor.canonical([row[k] for k in key])
            payload = json.loads(json.dumps(row, default=str))
            if name == "orders":
                payload["paid_at"] = paid[rid].isoformat()
            projected[name][rid] = payload
    return projected, {"tables": provenance, "retail": retail_meta, "rees46": rees_meta}, paid


def owned_container(root, token, password):
    args = [*demo.DOCKER, "create", "--name", f"elp-v216-b2-demo-{token}", "--pull", "never",
            "--network", "none", "--read-only", "--restart", "no", "--no-healthcheck",
            "--label", f"{demo.LABEL}={token}", "--memory", "256m", "--cpus", "1",
            "--pids-limit", "80", "--shm-size", "32m", "--log-driver", "none",
            "--tmpfs", "/tmp:rw,nosuid,nodev,noexec,size=8m",
            "--mount", f"type=bind,source={root / 'pg'},target=/var/lib/postgresql",
            "--mount", f"type=bind,source={root / 's'},target=/var/run/postgresql",
            "--env", "PGDATA=/var/lib/postgresql/b2data", "--env", f"POSTGRES_DB={demo.DATABASE}",
            "--env", "POSTGRES_PASSWORD",
            "--env", "POSTGRES_INITDB_ARGS=--auth-local=scram-sha-256 --auth-host=reject --locale=C.UTF-8",
            "--env", "POSTGRES_HOST_AUTH_METHOD=reject", demo.IMAGE, *demo.COMMAND]
    return subprocess.check_output(args, env=dict(os.environ, POSTGRES_PASSWORD=password),
                                   text=True, timeout=15).strip()


def provision(conn, owner):
    identity = conn.execute("""SELECT current_database(), current_user, inet_server_addr() IS NULL,
                              current_setting('listen_addresses'), current_setting('wal_level'),
                              system_identifier::text FROM pg_control_system()""").fetchone()
    assert identity[:5] == (demo.DATABASE, "postgres", True, "", "logical")
    system_id = identity[-1]
    roles = {role: secrets.token_hex(24) for role in set(demo.ROLES.values())}
    with conn.transaction():
        conn.execute("REVOKE ALL ON DATABASE elp_b2_demo FROM PUBLIC")
        conn.execute("REVOKE ALL ON SCHEMA public FROM PUBLIC")
        conn.execute("CREATE SCHEMA b2_demo AUTHORIZATION postgres")
        for role, password in roles.items():
            replication = sql.SQL("REPLICATION") if role == demo.ROLES["cdc"] else sql.SQL("NOREPLICATION")
            conn.execute(sql.SQL("CREATE ROLE {} LOGIN {} PASSWORD {}").format(
                sql.Identifier(role), replication, sql.Literal(password)))
            conn.execute(sql.SQL("GRANT CONNECT ON DATABASE elp_b2_demo TO {}").format(sql.Identifier(role)))
            conn.execute(sql.SQL("GRANT USAGE ON SCHEMA b2_demo TO {}").format(sql.Identifier(role)))
            conn.execute(sql.SQL("GRANT EXECUTE ON FUNCTION pg_control_system() TO {}").format(sql.Identifier(role)))
        conn.execute("""CREATE TABLE b2_demo.orders (
            order_id text PRIMARY KEY, customer_id text, paid_at timestamptz,
            data_origin text NOT NULL, is_cancel_invoice boolean NOT NULL,
            ingest_seq bigint GENERATED ALWAYS AS IDENTITY, ingest_at timestamptz NOT NULL)""")
        conn.execute("ALTER TABLE b2_demo.orders REPLICA IDENTITY FULL")
        for name in demo.SOURCES.keys() - {"orders"}:
            conn.execute(sql.SQL("""CREATE TABLE {} (
                row_key text PRIMARY KEY, payload jsonb NOT NULL, data_origin text NOT NULL,
                ingest_seq bigint GENERATED ALWAYS AS IDENTITY, ingest_at timestamptz NOT NULL)""").format(
                sql.Identifier(demo.SCHEMA, name)))
        conn.execute("GRANT SELECT ON ALL TABLES IN SCHEMA b2_demo TO b2_demo_read")
        conn.execute("GRANT SELECT ON b2_demo.orders TO b2_demo_cdc")
        conn.execute("CREATE PUBLICATION elp_b2_demo_orders FOR TABLE b2_demo.orders "
                     "WITH (publish = 'insert,update,delete')")
    access = dict(owner, roles=roles, database=demo.DATABASE, system_id=system_id)
    return access


def insert(conn, name, key, payload, origin, at):
    if name == "orders":
        conn.execute("""INSERT INTO b2_demo.orders
            (order_id, customer_id, paid_at, data_origin, is_cancel_invoice, ingest_at)
            VALUES (%s, %s, %s, %s, %s, %s)""",
                     (key, payload["customer_id"], payload["paid_at"], origin,
                      payload["is_cancel_invoice"], at))
    else:
        conn.execute(sql.SQL("""INSERT INTO {} (row_key, payload, data_origin, ingest_at)
            VALUES (%s, %s, %s, %s)""").format(sql.Identifier(demo.SCHEMA, name)),
                     (key, Jsonb(payload), origin, at))


def worker(root, mode, run_id):
    call = subprocess.run([sys.executable, "-B", "-m", "generalization.b2_demo", str(root), mode, run_id],
                          timeout=25, capture_output=True, text=True, check=False)
    if call.returncode:
        raise RuntimeError(f"{run_id} capture failed\n{call.stderr}")
    return json.loads(call.stdout)


def scan(root, name):
    return demo.local_catalog(root / "iceberg").load_table(name).scan().to_arrow().to_pylist()


def test_incremental(root, admin, admin_password, rows, access):
    items = list(rows["order_items"].items())
    early, late, newer = items[:3]
    with admin.transaction():
        for name, table in rows.items():
            for key, payload in ([early, *items[3:]] if name == "order_items" else table.items()):
                insert(admin, name, key, payload, "real", BASE_TIME)
    with closing(demo.connect(root, "postgres", admin_password, read_only=False)) as uncommitted:
        with uncommitted.transaction():
            insert(uncommitted, "order_items", *late, "replay", BASE_TIME + timedelta(seconds=1))
            insert(admin, "order_items", *newer, "replay", BASE_TIME + timedelta(seconds=2))
            first = worker(root, "incremental", "source-visible")
            assert first["order_items"]["added"] == 63
            selected = {r["event_id"] for r in scan(root, ("bronze", "order_items"))}
            assert late[0] not in selected and newer[0] in selected
    second = worker(root, "incremental", "after-late-commit")
    assert second["order_items"]["added"] == 1 and second["order_items"]["redelivered"] == 63
    final = worker(root, "reconcile", "source-reconcile")
    assert all(s["added"] == 0 for s in final.values())

    comparisons = {}
    role = demo.ROLES["incremental"]
    with closing(demo.connect(root, role, access["roles"][role], read_only=True)) as reader:
        for name, expected in rows.items():
            relation = sql.Identifier(demo.SCHEMA, name)
            keys = sql.SQL("order_id") if name == "orders" else sql.SQL("row_key")
            values = (sql.SQL("to_jsonb(t) - 'ingest_at' - 'ingest_seq' - 'data_origin'")
                      if name == "orders" else sql.SQL("payload"))
            actual = reader.execute(sql.SQL("SELECT {}, {}, data_origin, ingest_seq, ingest_at FROM {} t")
                                    .format(keys, values, relation)).fetchall()
            pg = {row[0]: row[1] for row in actual}
            iceberg = scan(root, ("bronze", name))
            found = {row["event_id"]: json.loads(row["payload"]) for row in iceberg}
            assert len(expected) == len(actual) == len(iceberg) and pg == found == expected, name
            wire = {key: (origin, seq, at) for key, _, origin, seq, at in actual}
            for row in iceberg:
                rid = row["event_id"]
                origin = "replay" if name == "order_items" and rid in (late[0], newer[0]) else "real"
                assert wire[rid] == (origin, row["seq"], row["created_at"])
                assert (row["source_id"], row["source_table"], row["capture_path"]) == (
                    demo.SOURCES[name], f"b2_demo.{name}", "incremental")
            comparisons[name] = {"rows": len(expected), "missing": 0, "duplicate": 0, "extra": 0,
                                 "canonical_sha256": sha256(
                                     donor.canonical(expected).encode()).hexdigest()}
            if name == "order_items":
                assert wire[late[0]][1] < wire[newer[0]][1]
    return {"first": first, "late_commit": second, "restart_reconcile": final, "comparisons": comparisons}


def demo_event_time(value):
    return datetime.fromisoformat(value).astimezone(UTC)


def test_cdc(root, admin, orders, paid):
    assert admin.execute("SELECT slot_name FROM pg_create_logical_replication_slot(%s, 'pgoutput')",
                         (demo.SLOT,)).fetchone() == (demo.SLOT,)
    baseline = worker(root, "bootstrap", "retail-original")
    assert baseline["added"] == len(orders)
    original = scan(root, demo.ORDER_LOG)
    assert {r["order_id"]: demo_event_time(json.loads(r["after"])["paid_at"]) for r in original} == paid
    assert all(r["data_origin"] == "real" for r in original)
    target = next(iter(orders))
    added = "b2-demo-simulated-order"
    added_time = paid[target] + timedelta(minutes=1)
    corrected = paid[target] + timedelta(minutes=2)
    expected = [("INSERT", added, None, added_time), ("UPDATE", target, paid[target], corrected),
                ("DELETE", target, corrected, None)]

    def emit(op, key):
        admin.execute("SELECT pg_logical_emit_message(true, 'elp_b2_origin', %s)",
                      (donor.canonical(dict(op=op, order_id=key, data_origin="simulated_change")),))

    with admin.transaction():
        emit("INSERT", added)
        insert(admin, "orders", added, dict(orders[target], paid_at=added_time), "simulated_change", BASE_TIME)
        emit("UPDATE", target)
        admin.execute("UPDATE b2_demo.orders SET paid_at=%s,data_origin='simulated_change' WHERE order_id=%s",
                      (corrected, target))
    update = worker(root, "cdc", "retail-correct")
    assert update["added"] == 2
    projection = donor.events_from_bronze(scan(root, demo.ORDER_LOG), demo.EVENTS_FROM)
    event = f"online_retail_ii:orders:{target}:order_paid"
    assert projection[event] == {"event_ts": corrected.isoformat(), "data_origin": "simulated_change"}
    with admin.transaction():
        emit("DELETE", target)
        admin.execute("DELETE FROM b2_demo.orders WHERE order_id=%s", (target,))
    delete = worker(root, "cdc", "retail-delete")
    retry = worker(root, "cdc", "retail-consumer-reopen")
    assert delete["added"] == 1 and retry["seen"] == retry["added"] == 0
    assert retry["confirmed_before"] == retry["confirmed_after"] == delete["confirmed_after"]
    rows = scan(root, demo.ORDER_LOG)
    changes = sorted((r for r in rows if r["op"] != "SNAPSHOT"),
                     key=lambda r: (donor.lsn_int(r["end_lsn"]), r["ordinal"]))

    def timestamp(image):
        return demo_event_time(json.loads(image)["paid_at"]) if image else None

    assert [(r["op"], r["order_id"], timestamp(r["before"]), timestamp(r["after"]))
            for r in changes] == expected
    assert all(r["data_origin"] == "simulated_change" for r in changes)
    assert json.loads(changes[1]["before"])["data_origin"] == "real"
    assert len(rows) == len(orders) + len(expected) == len({(r["end_lsn"], r["ordinal"]) for r in rows})
    final = donor.events_from_bronze(rows, demo.EVENTS_FROM)
    expected_events = {f"online_retail_ii:orders:{key}:order_paid": {
        "event_ts": ts.isoformat(), "data_origin": "real"} for key, ts in paid.items() if key != target}
    expected_events[f"online_retail_ii:orders:{added}:order_paid"] = {
        "event_ts": added_time.isoformat(), "data_origin": "simulated_change"}
    assert final == expected_events and event not in final
    assert dict(admin.execute("SELECT order_id, paid_at FROM b2_demo.orders")) == (
        {key: ts for key, ts in paid.items() if key != target} | {added: added_time})
    return dict(baseline=baseline, correction=update, delete=delete, reopened=retry,
                order=[r["op"] for r in changes], final_events=len(final), stable_event_correction=True,
                deleted_event_absent=True, missing=0, duplicate=0, extra=0)


def main():
    root = Path(sys.argv[1]).absolute()
    assert root.parent == HERE.parents[2] and len(os.fsencode(root / "s/.s.PGSQL.5432")) < 108
    os.umask(0o077)
    root.mkdir()
    for child in ("s", "pg", "iceberg"):
        (root / child).mkdir()
    (root / "pg").chmod(0o755)
    token, password = secrets.token_hex(8), secrets.token_hex(24)
    rows, source, paid = original_rows(Path(sys.argv[2]))
    # Fail closed with no marker. A network/SQL call here would fail the test.
    with patch.object(demo.psycopg, "connect", side_effect=AssertionError("attempted connection")):
        try:
            demo.capture(root, "incremental", "missing-owner")
        except FileNotFoundError:
            pass
        else:
            raise AssertionError("missing owner accepted")
    assert not list((root / "iceberg").iterdir())
    cid = owned_container(root, token, password)
    owner = {"token": token, "container": cid}
    record(root / "owner.json", owner)
    stopped = False
    try:
        demo.docker("start", cid)
        for _ in range(80):
            status = subprocess.run([*demo.DOCKER, "exec", cid, "sh", "-c",
                                     'test "$(head -1 "$PGDATA/postmaster.pid" 2>/dev/null)" = 1'],
                                    capture_output=True, timeout=3)
            if status.returncode == 0 and (root / "s/.s.PGSQL.5432").is_socket():
                break
            time.sleep(0.15)
        else:
            raise RuntimeError("owned PostgreSQL failed to start")
        demo.checked_target(root, credentials=False)
        with closing(demo.connect(root, "postgres", password, read_only=False)) as admin:
            access = provision(admin, owner)
            record(root / "access.json", access)
            with patch.object(demo, "docker", return_value="[]"), patch.object(
                    demo.psycopg, "connect", side_effect=AssertionError("attempted connection")):
                try:
                    demo.capture(root, "incremental", "bad-container")
                except ValueError:
                    pass
                else:
                    raise AssertionError("wrong container accepted")
            incremental = test_incremental(root, admin, password, rows, access)
            cdc = test_cdc(root, admin, rows["orders"], paid)
            followup = worker(root, "incremental", "immutable-sources-after-cdc")
            assert set(followup) == set(demo.SOURCES) - {"orders"}
            assert all(result["added"] == 0 for result in followup.values())
            incremental["after_cdc"] = followup
            version = admin.info.server_version
        storage = list((root / "iceberg" / "warehouse").rglob("*"))
        metadata_count = sum(p.name.endswith(".metadata.json") for p in storage)
        assert metadata_count and any(p.suffix == ".parquet" for p in storage) and any(
            p.suffix == ".avro" for p in storage)
        proof = dict(source=source, incremental=incremental, cdc=cdc, container=cid,
                     name=f"elp-v216-b2-demo-{token}", system_id=access["system_id"], server_version=version,
                     network="none", ports=0, socket_inode=(root / "s/.s.PGSQL.5432").stat().st_ino,
                     socket_mode=oct(stat.S_IMODE((root / "s").stat().st_mode)),
                     ownership_gate_negative=["missing_owner", "wrong_container"],
                     iceberg_metadata_files=metadata_count, postgres_roles=sorted(access["roles"]))
    finally:
        demo.docker("stop", "-t", "5", cid)
        stopped = (demo.docker("inspect", "-f", "{{.State.Running}}", cid) == "false"
                   and not (root / "s/.s.PGSQL.5432").exists())
        record(root / "lifecycle.json", {"container": cid, "stopped": stopped})
        assert stopped
    record(root / "python-evidence.json", dict(proof, stopped=stopped))


if __name__ == "__main__":
    main()
