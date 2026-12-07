"""Load and verify the initial I1 game seed through Iceberg and PostgreSQL."""
import argparse
import fcntl
import hashlib
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote, urlsplit

import psycopg
import pyarrow as pa
from psycopg.types.json import Jsonb
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import IntegerType, NestedField, StringType, TimestamptzType

ROOT = Path(__file__).resolve().parent
STORAGE = ROOT.parent / "storage"
SOURCE = ROOT.parent / "game-source"
REVISION = "21403885b3344aed1645021637d61226652e1d39"
SEED_SHA256 = "f6e01efd98280154d7ba9e4e8afd33c57006802e302ff799a5e2addb9fc9c932"
OWNER = "I1 game-batch-gold seed snapshot v1"
SCHEMAS = ("silver_game_i1", "stage_game_i1", "gold_game_i1")
TIME_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"
TABLES = {
    "players": Schema(
        NestedField(1, "player_id", IntegerType(), required=True),
        NestedField(2, "synthetic_alias", StringType(), required=True),
        NestedField(3, "region", StringType(), required=True),
        identifier_field_ids=[1],
    ),
    "matches": Schema(
        NestedField(1, "match_id", IntegerType(), required=True),
        NestedField(2, "played_at", TimestamptzType(), required=True),
        NestedField(3, "player_id", IntegerType(), required=True),
        NestedField(4, "game_mode", StringType(), required=True),
        NestedField(5, "score", IntegerType(), required=True),
        identifier_field_ids=[1],
    ),
}

sys.path.insert(0, str(SOURCE))
from oracle import expected, verify  # noqa: E402


class ExactMismatch(RuntimeError):
    pass


def exact(label, observed, reference):
    if observed != reference:
        raise ExactMismatch(f"{label}: exact row comparison failed")


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def connection(contract, role, *, read_only):
    access = contract["database_access"]
    entry = access[role]
    service, database, user = {
        "game_reader": ("elp-ops-db", "elp_ops", "elp_i1_game_read"),
        "mart": ("elp-mart-db", "elp_mart", "elp_mart"),
    }[role]
    if (entry["service"], entry["database"], entry["user"]) != (service, database, user):
        raise RuntimeError(f"Unexpected {role} identity in storage contract")
    port = entry["host_port"]
    listener = subprocess.check_output(
        [STORAGE / "storage-compose", "port", service, "5432"], text=True
    ).strip()
    if access["host"] != "127.0.0.1" or listener != f"127.0.0.1:{port}":
        raise RuntimeError(f"{service} listener differs from the storage contract")
    return psycopg.connect(
        host=access["host"], port=port, dbname=database, user=user,
        passfile=STORAGE / entry.get("host_pgpass", access["secrets"]["host_pgpass"]),
        connect_timeout=5,
        options=(
            "-c search_path=pg_catalog -c timezone=UTC -c lock_timeout=5000 "
            "-c statement_timeout=30000 "
            f"-c default_transaction_read_only={'on' if read_only else 'off'}"
        ),
        autocommit=True,
    )


def extract(contract):
    # Run the inherited read-only snapshot query with the storage reader account.
    readback = "\n".join(
        line for line in (SOURCE / "readback.sql").read_text().splitlines()
        if not line.startswith("\\")
    )
    with connection(contract, "game_reader", read_only=True) as conn:
        identity = conn.execute(
            "SELECT current_database(), current_user, current_setting('wal_level'), "
            "current_setting('transaction_read_only')"
        ).fetchone()
        exact("Operational connection", identity, ("elp_ops", "elp_i1_game_read", "logical", "on"))
        with psycopg.ClientCursor(conn) as cur:
            cur.execute(readback)
            while cur.description is None and cur.nextset():
                pass
            observed = cur.fetchone()[0]
    return observed, verify(observed)


def arrow_rows(table, rows):
    schema = TABLES[table].as_arrow()
    records = []
    for row in rows:
        values = list(row)
        if table == "matches":
            values[1] = datetime.strptime(values[1], TIME_FORMAT).replace(tzinfo=timezone.utc)
        records.append(dict(zip(schema.names, values, strict=True)))
    return pa.Table.from_pylist(records, schema=schema)


def scan_rows(table, iceberg_table):
    records = iceberg_table.scan().to_arrow().to_pylist()
    columns = TABLES[table].as_arrow().names
    rows = []
    for record in sorted(records, key=lambda record: record[columns[0]]):
        row = [record[column] for column in columns]
        if table == "matches":
            row[1] = row[1].astimezone(timezone.utc).strftime(TIME_FORMAT)
        rows.append(row)
    return rows


def bronze(contract, observed, *, write):
    batch = contract["iceberg"]["batch"]
    if (batch["catalog_type"], batch["relative_path"], batch["catalog_file"]) != (
        "SqlCatalog", "lake/batch", "lake/batch/catalog.sqlite"
    ):
        raise RuntimeError("Unexpected storage worker batch contract")
    warehouse = ROOT / batch["relative_path"]
    db = ROOT / batch["catalog_file"]
    worker_warehouse = STORAGE / batch["relative_path"]
    if warehouse.resolve() != warehouse or db.resolve() != db:
        raise RuntimeError("Candidate batch path resolves outside its declared location")
    if warehouse.exists() and warehouse.samefile(worker_warehouse):
        raise RuntimeError("Candidate batch lake does not have an independent path")
    worker_db = STORAGE / batch["catalog_file"]
    if db.exists() and db.samefile(worker_db):
        raise RuntimeError("Candidate catalog aliases the storage worker catalog")
    if write:
        warehouse.mkdir(parents=True, exist_ok=True)
    elif not db.is_file():
        raise RuntimeError("Candidate catalog is missing")

    def open_catalog(writable):
        uri = f"sqlite:///{db}" if writable else f"sqlite:///file:{db}?mode=ro&uri=true"
        return SqlCatalog(batch["catalog_name"], uri=uri, warehouse=warehouse.as_uri(),
                          init_catalog_tables=str(writable).lower())

    identifiers = {table: f"bronze.game_synthetic_{table}" for table in TABLES}
    if write:
        writer = open_catalog(True)
        try:
            writer.create_namespace_if_not_exists("bronze")
            for table, identifier in identifiers.items():
                iceberg_table = writer.create_table_if_not_exists(identifier, TABLES[table])
                exact(f"{table} Iceberg schema", iceberg_table.schema(), TABLES[table])
                location = urlsplit(iceberg_table.location())
                table_path = Path(unquote(location.path)).resolve()
                if location.scheme != "file" or location.netloc or not table_path.is_relative_to(warehouse):
                    raise RuntimeError(f"{identifier} is outside the candidate warehouse")
                if iceberg_table.current_snapshot() is None:
                    iceberg_table.append(arrow_rows(table, observed[table]))
        finally:
            writer.engine.dispose()

    rows, snapshots = {}, {}
    reader = open_catalog(False)
    try:
        for table, identifier in identifiers.items():
            iceberg_table = reader.load_table(identifier)
            exact(f"{table} Iceberg schema", iceberg_table.schema(), TABLES[table])
            rows[table] = scan_rows(table, iceberg_table)
            exact(f"{table} Iceberg readback", rows[table], observed[table])
            snapshots[identifier] = str(iceberg_table.current_snapshot().snapshot_id)
    finally:
        reader.engine.dispose()
    return rows, snapshots


def check_schemas(conn, *, create):
    current = conn.execute("""
        SELECT nspname, pg_get_userbyid(nspowner), obj_description(oid, 'pg_namespace')
        FROM pg_namespace WHERE nspname = ANY(%s) ORDER BY nspname
    """, [list(SCHEMAS)]).fetchall()
    if create and not current:
        conn.execute((ROOT / "mart-schema.sql").read_text())
    else:
        exact("Mart schema ownership", current,
              [(schema, "elp_mart", OWNER) for schema in sorted(SCHEMAS)])


def silver_rows(conn):
    return {
        "players": [list(row) for row in conn.execute(
            "SELECT player_id, synthetic_alias, region FROM silver_game_i1.players_current "
            "ORDER BY player_id"
        )],
        "matches": [list(row) for row in conn.execute(
            "SELECT match_id, to_char(played_at AT TIME ZONE 'UTC', "
            "'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'), player_id, game_mode, score "
            "FROM silver_game_i1.matches ORDER BY match_id"
        )],
    }


def daily_rows(conn, *, published):
    query = (
        "SELECT play_day, match_count, active_players, total_score "
        "FROM gold_game_i1.daily_game_activity ORDER BY play_day" if published else
        "SELECT play_day, match_count, active_players, total_score "
        "FROM stage_game_i1.daily_game_activity ORDER BY play_day"
    )
    return [[day.isoformat(), count, players, score] for day, count, players, score
            in conn.execute(query)]


def publication(conn):
    return conn.execute(
        "SELECT lineage, published_at FROM stage_game_i1.publication WHERE singleton"
    ).fetchone()


def build_candidate(conn, rows):
    conn.execute("DELETE FROM silver_game_i1.matches")
    conn.execute("DELETE FROM silver_game_i1.players_current")
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO silver_game_i1.players_current VALUES (%s, %s, %s)", rows["players"]
        )
        cur.executemany(
            "INSERT INTO silver_game_i1.matches VALUES (%s, %s::timestamptz, %s, %s, %s)",
            rows["matches"],
        )
    conn.execute("DELETE FROM stage_game_i1.daily_game_activity")
    conn.execute((ROOT / "daily-game-activity.sql").read_text())


def publish(contract, rows, oracle_daily, lineage, *, check_rollback=False):
    with connection(contract, "mart", read_only=False) as conn, conn.transaction():
        exact("Mart connection", conn.execute("SELECT current_database(), current_user").fetchone(),
              ("elp_mart", "elp_mart"))
        conn.execute("SELECT pg_advisory_xact_lock(1044571, 1)")
        check_schemas(conn, create=not check_rollback)
        conn.execute("""
            LOCK TABLE silver_game_i1.players_current, silver_game_i1.matches,
                       stage_game_i1.daily_game_activity, stage_game_i1.publication,
                       gold_game_i1.daily_game_activity IN SHARE ROW EXCLUSIVE MODE
        """)
        build_candidate(conn, rows)
        exact("Silver readback", silver_rows(conn), rows)
        if check_rollback:
            conn.execute("DELETE FROM stage_game_i1.daily_game_activity")
        exact("Stage daily_game_activity", daily_rows(conn, published=False), oracle_daily)

        receipt = publication(conn)
        if receipt is not None:
            exact("Published lineage", receipt[0], lineage)
            exact("Published daily_game_activity", daily_rows(conn, published=True), oracle_daily)
            return "reused"
        if daily_rows(conn, published=True):
            raise RuntimeError("Existing Gold rows have no candidate publication receipt")
        conn.execute("""
            INSERT INTO gold_game_i1.daily_game_activity
            SELECT play_day, match_count, active_players, total_score
            FROM stage_game_i1.daily_game_activity
        """)
        exact("Gold before commit", daily_rows(conn, published=True), oracle_daily)
        conn.execute("INSERT INTO stage_game_i1.publication (singleton, lineage) VALUES (true, %s)",
                     [Jsonb(lineage)])
        return "published"


def verify_mart(contract, rows, oracle_daily, lineage):
    with connection(contract, "mart", read_only=True) as conn, conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        check_schemas(conn, create=False)
        exact("Persisted Silver", silver_rows(conn), rows)
        exact("Persisted stage", daily_rows(conn, published=False), oracle_daily)
        exact("Persisted Gold", daily_rows(conn, published=True), oracle_daily)
        receipt = publication(conn)
        if receipt is None:
            raise RuntimeError("Publication receipt is missing")
        exact("Persisted lineage", receipt[0], lineage)
        return receipt[1].isoformat()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--verify", action="store_true", help="read back the source, Iceberg and mart")
    mode.add_argument("--check-rollback", action="store_true", help="verify the stage mismatch rolls back")
    args = parser.parse_args()

    contract = json.loads((STORAGE / "storage-contract.json").read_text())
    if (contract["project"], contract["baseline"]["commit"], contract["game_seed"]["sha256"]) != (
        "elp-i1-game-demo", REVISION, SEED_SHA256
    ):
        raise RuntimeError("Storage project, planning revision or seed fingerprint does not match")

    lake_before = sha256(STORAGE / contract["iceberg"]["batch"]["catalog_file"])
    observed, counts = extract(contract)
    oracle_daily = expected()["daily_game_activity"]
    rows, snapshots = bronze(contract, observed, write=not (args.verify or args.check_rollback))
    lineage = {
        "planning_revision": REVISION, "seed_sha256": SEED_SHA256,
        "source_mapping_sha256": sha256(SOURCE / "source-mapping.json"),
        "model_sql_sha256": sha256(ROOT / "daily-game-activity.sql"), "bronze_snapshots": snapshots,
    }
    if args.check_rollback:
        before = verify_mart(contract, rows, oracle_daily, lineage)
        try:
            publish(contract, rows, oracle_daily, lineage, check_rollback=True)
        except ExactMismatch as error:
            if str(error) != "Stage daily_game_activity: exact row comparison failed":
                raise
        else:
            raise RuntimeError("Invalid stage unexpectedly reached publication")
        exact("Receipt after rollback", verify_mart(contract, rows, oracle_daily, lineage), before)
        action = "stage_mismatch_rolled_back"
    elif args.verify:
        action = "verified"
    else:
        action = publish(contract, rows, oracle_daily, lineage)

    print(json.dumps({
        "status": action,
        "source": {"database": "elp_ops", "reader": "elp_i1_game_read", "exact_rows": counts},
        "bronze": {"catalog": "SqlCatalog", "path": "lake/batch", "snapshots": snapshots,
                   "exact_rows": {table: len(data) for table, data in rows.items()}},
        "mart": {"database": "elp_mart", "gold": "gold_game_i1.daily_game_activity",
                 "published_at": verify_mart(contract, rows, oracle_daily, lineage),
                 "exact_rows": oracle_daily, "lineage": lineage},
        "storage_worker_catalog_sha256_before": lake_before,
        "storage_worker_catalog_sha256_after": sha256(
            STORAGE / contract["iceberg"]["batch"]["catalog_file"]
        ),
    }, indent=2))


if __name__ == "__main__":
    # The directory lock covers both the candidate Iceberg writes and mart publication.
    fd = os.open(ROOT, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        main()
    finally:
        os.close(fd)
