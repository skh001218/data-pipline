"""D-22 demonstration for a private PostgreSQL database and Iceberg warehouse."""

from contextlib import closing
import fcntl
from itertools import islice
import json
from zipfile import ZipFile

from psycopg import sql

from . import b2_capture as capture, xlsx_reader as xlsx
from .source_v2.retail_u01 import load_retail_u01


SOURCE_ID = "online_retail_ii"
SOURCE_TABLE = "demo.customers"
SLOT = "elp_b4_customers"
TABLE = ("bronze", "online_retail_ii_customers")
PREFIX = b"elp_b4_origin"
ORIGIN = "simulated_change"
COLUMNS = ("customer_id", "tier", "data_origin")
RELATION = capture.full_identity_relation(SOURCE_TABLE, COLUMNS, (25, 25, 25))
SCHEMA = capture.CDC_SCHEMA.set(
    capture.CDC_SCHEMA.get_field_index("order_id"),
    capture.CDC_SCHEMA.field("order_id").with_name("customer_id"),
)

SCHEMAS = """
CREATE SCHEMA demo;
CREATE TABLE demo.customers (
    customer_id text PRIMARY KEY, tier text,
    data_origin text NOT NULL CHECK (data_origin IN ('real', 'simulated_change'))
);
ALTER TABLE demo.customers REPLICA IDENTITY FULL;
CREATE TABLE demo.orders (
    order_id text PRIMARY KEY, customer_id text,
    paid_at timestamptz NOT NULL, data_origin text NOT NULL
);
CREATE SCHEMA silver;
CREATE TABLE silver.customers_scd2 (
    customer_id text NOT NULL, tier text NOT NULL,
    valid_from timestamptz NOT NULL, valid_to timestamptz,
    data_origin text NOT NULL CHECK (data_origin = 'simulated_change'),
    PRIMARY KEY (customer_id, valid_from),
    CHECK (valid_to IS NULL OR valid_from < valid_to)
);
CREATE SCHEMA gold_demo;
CREATE TABLE gold_demo.order_tier_candidate (
    order_id text PRIMARY KEY, paid_at timestamptz NOT NULL, tier text NOT NULL,
    valid_from timestamptz, valid_to timestamptz,
    invoice_data_origin text NOT NULL, tier_data_origin text,
    data_origin text NOT NULL CHECK (data_origin = 'simulated_change'),
    config_sha256 text NOT NULL, refresh_run_id text NOT NULL
);
CREATE TABLE gold_demo.orders_by_tier_candidate (
    tier text PRIMARY KEY, order_count bigint NOT NULL, data_origin text NOT NULL,
    config_sha256 text NOT NULL, refresh_run_id text NOT NULL
);
"""

AS_OF = """
SELECT o.order_id, o.paid_at, d.tier, d.valid_from, d.valid_to,
       o.data_origin AS invoice_data_origin, d.data_origin AS tier_data_origin
FROM demo.orders o
LEFT JOIN silver.customers_scd2 d ON d.customer_id = o.customer_id
    AND d.valid_from <= o.paid_at AND (d.valid_to IS NULL OR o.paid_at < d.valid_to)
"""


def read_invoice_sample(workbook, source_contract, settings_path, line_limit):
    """Read the bounded, fingerprinted prefix using the Retail parser and U-01 mapping."""
    contract, _ = load_retail_u01(source_contract, settings_path)
    projected = {}
    lines = []
    with ZipFile(workbook) as archive:
        epoch, sheets = xlsx._metadata(archive, contract["input"]["format"]["sheets"])
        with closing(xlsx._SharedStrings(archive)) as strings, closing(
            xlsx._elements(archive, sheets[0], xlsx.NS + "row")
        ) as stream:
            physical, header = xlsx._cells(next(stream), strings)
            capture.require(physical == 1, "unexpected Retail header row")
            columns = {value: col for col, (value, _) in header.items()}
            for ordinal, element in enumerate(islice(stream, line_limit), 1):
                physical, cells = xlsx._cells(element, strings)
                capture.require(physical == ordinal + 1, "Retail prefix has a gap")
                values = {name: cells.get(col, ("", "n"))[0] for name, col in columns.items()}
                kinds = {name: cells.get(col, ("", "n"))[1] for name, col in columns.items()}
                row = xlsx._common(values, kinds, contract, epoch, str(ordinal))
                invoice = row["attributes"]["invoice"]
                capture.require(invoice.strip() and row["action"] == "sale",
                                "expected an observed normal Retail invoice")
                entry = (invoice, row["actor_id"], row["event_ts_utc"], row["data_origin"])
                capture.require(projected.setdefault(invoice, entry) == entry,
                                "invoice has conflicting customer or date")
                lines.append((invoice, ordinal, row["amount"]))
    capture.require(len(lines) == line_limit, "incomplete Retail sample")
    return list(projected.values()), lines


def create_bronze(root):
    cat = capture.catalog(root)
    cat.create_namespace(TABLE[0])
    cat.create_table(TABLE, SCHEMA)


def capture_customers(conn, root, config_hash, run_id):
    """Commit the customer WAL to Iceberg before advancing the B4 slot."""
    with (root / "capture.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        before = capture.confirmed(conn, SLOT)
        oid, = conn.execute("SELECT 'demo.customers'::regclass::oid").fetchone()
        frames = capture.peek(conn, SLOT)

        def metadata(origin):
            capture.require(origin == ORIGIN, "unexpected customer change origin")
            return dict(source_id=SOURCE_ID, source_table=SOURCE_TABLE, capture_path="cdc",
                        data_origin=origin, config_sha256=config_hash, capture_run_id=run_id)

        rows, end = capture.decode(frames, oid, config_hash, run_id, columns=COLUMNS,
                                   relation=RELATION, key="customer_id", prefix=PREFIX,
                                   row_metadata=metadata)
        table = capture.catalog(root).load_table(TABLE)
        result = capture.commit_rows(table, SCHEMA, rows, ("end_lsn", "ordinal"), config_hash, None)
        if end is not None:
            advanced, = conn.execute(
                "SELECT end_lsn::text FROM pg_replication_slot_advance(%s, %s)", (SLOT, end)
            ).fetchone()
            capture.require(advanced == end == capture.confirmed(conn, SLOT), "slot advance differs")
        return dict(result, confirmed_before=before, confirmed_after=capture.confirmed(conn, SLOT),
                    frame_kinds=[chr(frame[0]) for _, _, frame in frames])


def refresh_silver(conn, bronze_rows):
    """Build half-open intervals from commit time. A delete supplies the closing boundary."""
    rows = []
    for row in bronze_rows:
        after = json.loads(row["after"]) if row["after"] is not None else {}
        tier = after.get("tier")
        capture.require(row["data_origin"] == ORIGIN and row["committed_at"] is not None
                        and ((row["op"] == "DELETE" and not after) or
                             (row["op"] in ("INSERT", "UPDATE") and isinstance(tier, str) and tier
                              and after["customer_id"] == row["customer_id"]
                              and after["data_origin"] == ORIGIN)),
                        "invalid tier CDC row")
        rows.append((row["customer_id"], tier, row["op"], row["committed_at"],
                     row["end_lsn"], row["ordinal"], row["data_origin"]))

    with conn.transaction(), conn.cursor() as cur:
        cur.execute("""
            CREATE TEMP TABLE tier_changes (
                customer_id text NOT NULL, tier text, op text NOT NULL,
                committed_at timestamptz NOT NULL, end_lsn pg_lsn NOT NULL,
                ordinal int NOT NULL, data_origin text NOT NULL,
                PRIMARY KEY (end_lsn, ordinal)
            ) ON COMMIT DROP
        """)
        cur.executemany("INSERT INTO tier_changes VALUES (%s, %s, %s, %s, %s, %s, %s)", rows)
        capture.require(cur.execute("""
            SELECT customer_id FROM tier_changes GROUP BY customer_id, committed_at
            HAVING count(*) > 1 LIMIT 1
        """).fetchone() is None, "multiple tier transitions at one commit instant")
        cur.execute("LOCK TABLE silver.customers_scd2 IN ACCESS EXCLUSIVE MODE")
        cur.execute("DELETE FROM silver.customers_scd2")
        cur.execute("""
            INSERT INTO silver.customers_scd2
            SELECT customer_id, tier, committed_at, next_commit, data_origin FROM (
                SELECT *, lead(committed_at) OVER (
                    PARTITION BY customer_id ORDER BY committed_at, end_lsn, ordinal
                ) AS next_commit
                FROM tier_changes
            ) transitions WHERE op <> 'DELETE'
        """)


class CandidateRejected(ValueError):
    """The existing local candidate is retained when relationship checks fail."""


def refresh_gold_candidate(conn, config_hash, run_id):
    """Materialize only the isolated candidate, after checking its as-of input."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("""
            LOCK TABLE demo.orders, silver.customers_scd2 IN SHARE MODE;
            LOCK TABLE gold_demo.order_tier_candidate, gold_demo.orders_by_tier_candidate
                IN SHARE ROW EXCLUSIVE MODE
        """)
        cur.execute(sql.SQL("CREATE TEMP TABLE b4_matches ON COMMIT DROP AS ") + sql.SQL(AS_OF))
        ambiguous = cur.execute("""
            SELECT order_id, count(*) FROM b4_matches
            GROUP BY order_id HAVING count(*) > 1 ORDER BY order_id
        """).fetchall()
        if ambiguous:
            raise CandidateRejected("event_with_multiple_scd2_versions", ambiguous)
        if cur.execute("""
            SELECT 1 FROM silver.customers_scd2 a JOIN silver.customers_scd2 b
              ON a.customer_id = b.customer_id AND a.valid_from < b.valid_from
             AND (a.valid_to IS NULL OR b.valid_from < a.valid_to) LIMIT 1
        """).fetchone():
            raise CandidateRejected("overlapping_scd2_intervals")
        cur.execute("DELETE FROM gold_demo.order_tier_candidate")
        cur.execute("""
            INSERT INTO gold_demo.order_tier_candidate
            SELECT order_id, paid_at, coalesce(tier, 'unknown'), valid_from, valid_to,
                   invoice_data_origin, tier_data_origin, %s, %s, %s
            FROM b4_matches
        """, (ORIGIN, config_hash, run_id))
        cur.execute("DELETE FROM gold_demo.orders_by_tier_candidate")
        cur.execute("""
            INSERT INTO gold_demo.orders_by_tier_candidate
            SELECT tier, count(*), data_origin, config_sha256, refresh_run_id
            FROM gold_demo.order_tier_candidate
            GROUP BY tier, data_origin, config_sha256, refresh_run_id
        """)
