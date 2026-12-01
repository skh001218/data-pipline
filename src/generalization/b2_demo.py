"""Standalone capture for the isolated v21.6 demo PostgreSQL source."""

import argparse
from contextlib import closing
from datetime import timedelta
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess

import psycopg
from psycopg import sql
from pyiceberg.catalog.sql import SqlCatalog

from . import b2_capture as donor


DATABASE = "elp_b2_demo"
SCHEMA = "b2_demo"
SLOT = "elp_b2_demo_orders"
IMAGE = "sha256:e754b839f447639b7004895f4d8a4bfcb4e9dbe3a1bc035f27f646562a16fd61"
LABEL = "io.elp.b2-demo.owner"
DOCKER = ["docker", "--host=unix:///var/run/docker.sock"]
COMMAND = [
    "-c", "listen_addresses=", "-c", "unix_socket_directories=/var/run/postgresql",
    "-c", "wal_level=logical", "-c", "max_replication_slots=1",
    "-c", "max_slot_wal_keep_size=32MB", "-c", "shared_buffers=24MB", "-c", "timezone=UTC",
]
ROLES = {"incremental": "b2_demo_read", "reconcile": "b2_demo_read",
         "bootstrap": "b2_demo_cdc", "cdc": "b2_demo_cdc"}
SOURCES = {
    "orders": "online_retail_ii",
    "order_items": "online_retail_ii",
    "customers": "online_retail_ii",
    "retail_products": "online_retail_ii",
    "products": "rees46",
    "categories": "rees46",
}
ORDER_COLUMNS = ("order_id", "customer_id", "paid_at", "data_origin",
                 "is_cancel_invoice", "ingest_seq", "ingest_at")
RELATION = donor.full_identity_relation(f"{SCHEMA}.orders", ORDER_COLUMNS,
                                        (25, 25, 1184, 25, 16, 20, 1184))
EVENTS_FROM = {"order_paid": "paid_at"}
ORDER_LOG = ("bronze", "retail_order_changes")
OVERLAP = timedelta(minutes=15)


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def docker(*args):
    return subprocess.check_output([*DOCKER, *args], text=True, timeout=10).strip()


def private_path(path, kind):
    info = path.lstat()
    require(kind(info.st_mode) and info.st_uid == os.getuid() and not info.st_mode & 0o077,
            "local ownership or mode mismatch")


def checked_target(root, credentials=True):
    """Reject missing or inconsistent ownership evidence before opening PostgreSQL."""
    root = Path(root).absolute()
    require(root == root.resolve(), "symlinked root")
    private_path(root, stat.S_ISDIR)
    marker = root / "owner.json"
    private_path(marker, stat.S_ISREG)
    owner = json.loads(marker.read_text())
    token, container_id = owner["token"], owner["container"]
    require(re.fullmatch(r"[0-9a-f]{16}", token) and re.fullmatch(r"[0-9a-f]{64}", container_id),
            "invalid ownership identifiers")
    socket_directory = (root / "s").lstat()
    require(stat.S_ISDIR(socket_directory.st_mode), "socket directory is not a bind directory")
    private_path(root / "iceberg", stat.S_ISDIR)
    require(not any(path.is_symlink() for path in (root / "iceberg").rglob("*")),
            "symlinked Iceberg storage")
    c, = json.loads(docker("inspect", "--type", "container", container_id))
    settings = c["HostConfig"]
    mounts = {mount["Destination"]: (mount["Source"], mount["Type"], mount["RW"])
              for mount in c["Mounts"]}
    require(c["Id"] == container_id and c["Name"] == f"/elp-v216-b2-demo-{token}" and
            c["Image"] == IMAGE and c["Config"]["Cmd"] == COMMAND and c["Config"]["Labels"].get(LABEL) == token and
            settings["NetworkMode"] == "none" and not settings["PortBindings"] and
            settings["ReadonlyRootfs"] and not settings["Privileged"] and c["State"]["Running"] and
            mounts == {"/var/lib/postgresql": (str(root / "pg"), "bind", True),
                       "/var/run/postgresql": (str(root / "s"), "bind", True)} and
            not (root / "pg").is_symlink(), "container identity or isolation mismatch")
    socket = root / "s" / ".s.PGSQL.5432"
    info = socket.lstat()
    require(stat.S_ISSOCK(info.st_mode) and info.st_uid == socket_directory.st_uid and
            docker("exec", container_id, "stat", "-c", "%d:%i",
                   "/var/run/postgresql/.s.PGSQL.5432") == f"{info.st_dev}:{info.st_ino}",
            "socket identity mismatch")
    if credentials:
        marker = root / "access.json"
        private_path(marker, stat.S_ISREG)
        access = json.loads(marker.read_text())
        require(access["container"] == container_id and access["token"] == token and
                access["database"] == DATABASE and set(access["roles"]) == set(ROLES.values()) and
                re.fullmatch(r"[0-9]+", access["system_id"]), "role ownership evidence mismatch")
        return access
    return owner


def connect(root, username, password, *, read_only):
    return psycopg.connect(
        host=str(root / "s"), hostaddr="", port=5432, user=username, password=password,
        dbname=DATABASE, autocommit=True, connect_timeout=3,
        options=f"-c TimeZone=UTC -c statement_timeout=8000 "
                f"-c default_transaction_read_only={'on' if read_only else 'off'}",
    )


def check_session(conn, role, access):
    identity = conn.execute("""
        SELECT current_database(), current_user, session_user, inet_server_addr() IS NULL,
               current_setting('listen_addresses'), current_setting('wal_level'),
               (SELECT system_identifier::text FROM pg_control_system()),
               current_setting('transaction_read_only'), rolsuper, rolreplication,
               rolcreatedb, rolcreaterole, rolbypassrls,
               has_schema_privilege(current_user, 'b2_demo', 'CREATE'),
               has_database_privilege(current_user, current_database(), 'CREATE,TEMP')
        FROM pg_roles WHERE rolname = current_user
    """).fetchone()
    cdc = role == ROLES["cdc"]
    require(identity == (DATABASE, role, role, True, "", "logical", access["system_id"],
                         "off" if cdc else "on", False, cdc, False, False, False, False, False),
            "unexpected PostgreSQL identity or role privileges")
    tables = conn.execute("""
        SELECT c.relname, has_table_privilege(c.oid, 'SELECT'),
               has_table_privilege(c.oid, 'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER,REFERENCES')
        FROM pg_class c JOIN pg_namespace n ON c.relnamespace=n.oid
        WHERE n.nspname = %s AND c.relkind = 'r'
    """, (SCHEMA,)).fetchall()
    require(set(tables) == {(name, not cdc or name == "orders", False) for name in SOURCES},
            "unexpected table ACL")
    if cdc:
        require(conn.execute("""
            SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = %s
        """, (SLOT,)).fetchall() == [(SCHEMA, "orders")], "unexpected publication")
        require(conn.execute("""
            SELECT slot_name, plugin, database FROM pg_replication_slots WHERE slot_type='logical'
        """).fetchall() == [(SLOT, "pgoutput", DATABASE)], "unexpected replication slot")


def metadata(name, path, origin, config, run_id):
    require(origin in donor.ORIGINS, "unknown data origin")
    return dict(source_id=SOURCES[name], source_table=f"{SCHEMA}.{name}", capture_path=path,
                data_origin=origin, config_sha256=config, capture_run_id=run_id)


def incremental(conn, table, name, config, run_id, reconcile):
    times = table.scan(selected_fields=("created_at",)).to_arrow()["created_at"].to_pylist()
    watermark = max(times, default=None)
    lower = watermark - OVERLAP if watermark is not None and not reconcile else None
    relation = sql.Identifier(SCHEMA, name)
    if name == "orders":
        fields = sql.SQL("order_id, ingest_seq, ingest_at, "
                         "jsonb_build_object('order_id', order_id, 'customer_id', customer_id, "
                         "'paid_at', paid_at, 'is_cancel_invoice', is_cancel_invoice), data_origin")
    else:
        fields = sql.SQL("row_key, ingest_seq, ingest_at, payload, data_origin")
    query = sql.SQL("SELECT {} FROM {}").format(fields, relation)
    params = ()
    if lower is not None:
        query += sql.SQL(" WHERE ingest_at >= %s")
        params = (lower,)
    rows = [dict(metadata(name, "incremental", origin, config, run_id), event_id=key,
                 seq=seq, created_at=created, payload=donor.canonical(payload))
            for key, seq, created, payload, origin in conn.execute(query, params)]
    return dict(donor.commit_rows(table, donor.LOG_SCHEMA, rows, ("event_id",), config, None),
                lower=lower, watermark_before=watermark)


def bootstrap(conn, table, config, run_id):
    start = donor.confirmed(conn, SLOT)
    require(not donor.peek(conn, SLOT), "source changed before bootstrap")
    rows = []
    fields = sql.SQL(", ").join(map(sql.Identifier, ORDER_COLUMNS))
    query = sql.SQL("SELECT {} FROM {} ORDER BY order_id").format(
        fields, sql.Identifier(SCHEMA, "orders"))
    for ordinal, values in enumerate(conn.execute(query), 1):
        row = dict(zip(ORDER_COLUMNS, values, strict=True))
        for column in ("paid_at", "ingest_at"):
            if row[column] is not None:
                row[column] = str(row[column].isoformat(sep=" "))
        row["ingest_seq"] = str(row["ingest_seq"])
        row["is_cancel_invoice"] = "t" if row["is_cancel_invoice"] else "f"
        rows.append(dict(metadata("orders", "cdc", row["data_origin"], config, run_id),
                         end_lsn=start, ordinal=ordinal, xid=None, committed_at=None, op="SNAPSHOT",
                         order_id=row["order_id"], before=None, after=donor.canonical(row)))
    return donor.commit_rows(table, donor.CDC_SCHEMA, rows, ("end_lsn", "ordinal"), config, None)


def local_catalog(root):
    return SqlCatalog("elp_b2_demo", uri=f"sqlite:///{root / 'catalog.sqlite'}",
                      warehouse=(root / "warehouse").as_uri(),
                      **{"py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO"})


def capture(root, mode, run_id):
    root = Path(root).absolute()
    role = ROLES[mode]
    access = checked_target(root)
    config = hashlib.sha256(donor.canonical({
        "source": access["system_id"], "database": DATABASE, "schema": SCHEMA,
        "tables": SOURCES, "overlap_seconds": int(OVERLAP.total_seconds()),
        "slot": SLOT, "events_from": EVENTS_FROM,
    }).encode()).hexdigest()
    location = root / "iceberg"
    with (location / "capture.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        with closing(connect(root, role, access["roles"][role], read_only=mode not in {"bootstrap", "cdc"})) as conn:
            check_session(conn, role, access)
            cat = local_catalog(location)
            cat.create_namespace_if_not_exists("bronze")
            if mode in {"incremental", "reconcile"}:
                # Once orders are bootstrapped, their current state belongs to CDC.
                orders_in_cdc = cat.table_exists(ORDER_LOG) and (
                    cat.load_table(ORDER_LOG).current_snapshot() is not None)
                with conn.transaction():
                    conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                    return {
                        name: incremental(conn, cat.create_table_if_not_exists(("bronze", name), donor.LOG_SCHEMA),
                                          name, config, run_id, mode == "reconcile")
                        for name in SOURCES if name != "orders" or not orders_in_cdc
                    }
            table = cat.create_table_if_not_exists(ORDER_LOG, donor.CDC_SCHEMA)
            if mode == "bootstrap":
                require(table.current_snapshot() is None, "orders already bootstrapped")
                return bootstrap(conn, table, config, run_id)
            require(table.current_snapshot() is not None, "bootstrap required before CDC")
            return donor.cdc(
                conn, table, config, run_id, None, slot=SLOT, orders=f"{SCHEMA}.orders",
                columns=ORDER_COLUMNS, relation=RELATION,
                row_metadata=lambda origin: metadata("orders", "cdc", origin, config, run_id),
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("mode", choices=ROLES)
    parser.add_argument("run_id")
    args = parser.parse_args()
    print(json.dumps(capture(args.root, args.mode, args.run_id),
                     default=lambda value: value.isoformat()))


if __name__ == "__main__":
    main()
