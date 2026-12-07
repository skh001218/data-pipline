"""I1-02 loader and D-22 simulator for Dev's dedicated Retail PostgreSQL database."""

from argparse import ArgumentParser
from collections import Counter
from contextlib import closing
from decimal import Decimal
from hashlib import sha256
import json
import os
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg
from psycopg.types.json import Jsonb

from generalization.contracts import load_contract
from generalization.demo_input_retail import RetailOrderItem
from generalization.source_v2.retail_u01 import load_retail_u01
from generalization.xlsx_reader import iter_transaction_records, source_sha256


WORKBOOK_SHA256 = "bcbe73b35f5b7babf197fb0cb983a11f5d9ff929078d4aa53d171b1f2df2e980"
SCHEMA = Path(__file__).with_name("retail_schema.sql")
LOCK_SQL = "hashtext('elp:i1:online_retail_ii:v21.14')"
# Same logical-message contract as the B4 producer/capture pair.
WAL_PREFIX = "elp_b4_origin"
ORIGIN = "simulated_change"
STEPS = (
    (1, None, "basic"),
    (1, "basic", "plus"),
    (1, "plus", "premium"),
    (1, "premium", None),
    (2, None, "basic"),
)

COPY_STAGE = """
COPY stage_items (order_id, line_no, event_id, product_id, customer_id, created_at,
                  event_date, action, quantity, unit_price, description, country,
                  sheet_name, xlsx_row)
FROM STDIN
"""

KEY_QUERIES = {
    "orders": 'SELECT order_id FROM retail.orders ORDER BY order_id COLLATE "C"',
    "order_items": '''SELECT line_no, order_id, event_id FROM retail.order_items
                     ORDER BY line_no''',
    "customers": 'SELECT customer_id FROM retail.customers ORDER BY customer_id COLLATE "C"',
    "products": 'SELECT product_id FROM retail.products ORDER BY product_id COLLATE "C"',
}


def copy_source(conn, workbook, contract, calendar):
    """Stream the demo item projection plus line-level provenance and D-26 fields."""
    counts = Counter()
    with conn.cursor() as cursor, cursor.copy(COPY_STAGE) as copy, closing(
        iter_transaction_records(workbook, contract)
    ) as records:
        for record in records:
            source = record["bronze"]
            sheet, xlsx_row = source["sheet_name"], source["xlsx_row"]
            if not record["accepted"]:
                raise ValueError(f"{sheet} row {xlsx_row}: {record['reason']}")
            row = record["common"]
            attrs = row["attributes"]
            invoice = attrs["invoice"]
            if not invoice.strip():
                raise ValueError(f"{sheet} row {xlsx_row}: missing_invoice")
            item: RetailOrderItem = {
                "order_id": invoice,
                "line_no": record["record_no"],
                "event_id": record["event_id"],
                "product_id": row["object_id"],
                "created_at": row["event_ts_utc"],
                "quantity": row["quantity"],
                "unit_price": Decimal(attrs["Price"]),
            }
            copy.write_row((
                item["order_id"], item["line_no"], item["event_id"], item["product_id"],
                row["actor_id"], item["created_at"], item["created_at"].astimezone(calendar).date(),
                row["action"], item["quantity"], item["unit_price"], attrs["Description"] or None,
                attrs["Country"] or None, sheet, xlsx_row,
            ))
            counts[sheet] += 1
    return dict(counts)


def populate_source(conn):
    conflicts, = conn.execute("""
        SELECT count(*) FROM (
            SELECT order_id FROM stage_items GROUP BY order_id
            HAVING count(DISTINCT ROW(customer_id)) > 1
        ) conflicts
    """).fetchone()
    if conflicts:
        raise ValueError(f"conflicting_order: {conflicts} invoices have multiple customers")
    conn.execute("""
        INSERT INTO retail.orders (order_id, customer_id, created_at, paid_at, action)
        SELECT order_id, min(customer_id), min(created_at),
               CASE WHEN action = 'sale' THEN min(created_at) END, action
        FROM stage_items GROUP BY order_id, action
    """)
    conn.execute("""
        INSERT INTO retail.customers (customer_id)
        SELECT DISTINCT customer_id FROM stage_items WHERE customer_id IS NOT NULL
    """)
    conn.execute("""
        INSERT INTO retail.products (product_id) SELECT DISTINCT product_id FROM stage_items
    """)
    conn.execute("INSERT INTO retail.order_items SELECT * FROM stage_items")


def hash_line(digest, fields):
    values = tuple(map(str, fields))
    if any(any(separator in value for separator in ("\t", "\n", "\r")) for value in values):
        raise ValueError("unexpected separator in oracle comparison fields")
    digest.update(("\t".join(values) + "\n").encode("utf-8"))


def key_receipt(conn):
    result = {}
    for table, query in KEY_QUERIES.items():
        digest = sha256()
        count = 0
        with conn.cursor(name=f"receipt_{table}") as cursor:
            cursor.execute(query)
            for row in cursor:
                hash_line(digest, row)
                count += 1
        result[table] = {"rows": count, "sha256": digest.hexdigest()}
    return result


def decimal_text(amount):
    if not amount:
        return "0"
    value = format(amount, "f")
    return value.rstrip("0").rstrip(".") if "." in value else value


def verify(conn, expected):
    """Compare an independent source scan with a single read-only database snapshot."""
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        actual = key_receipt(conn)
        values = sha256()
        with conn.cursor(name="receipt_values") as cursor:
            cursor.execute("""
                SELECT line_no, product_id, coalesce(customer_id, ''), action,
                       to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US'),
                       event_date, trim_scale(quantity), trim_scale(unit_price), sheet_name, xlsx_row
                FROM retail.order_items ORDER BY line_no
            """)
            for record in cursor:
                line, product, actor, action, stamp, day, quantity, price, sheet, xlsx_row = record
                hash_line(values, (line, product, actor, action, stamp, day,
                                   decimal_text(quantity), decimal_text(price), sheet, xlsx_row))
        actual["item_values_sha256"] = values.hexdigest()
        daily = conn.execute("""
            SELECT event_date, count(*), count(*) FILTER (WHERE action = 'cancel'),
                sum(quantity * unit_price),
                coalesce(sum(quantity * unit_price) FILTER (WHERE action = 'cancel'), 0),
                count(DISTINCT order_id) FILTER (WHERE action = 'sale')
            FROM retail.order_items GROUP BY event_date ORDER BY event_date
        """).fetchall()
        calendar_errors, missing_customers = conn.execute("""
            SELECT count(*) FILTER (WHERE event_date <> (created_at AT TIME ZONE 'Europe/London')::date),
                   count(*) FILTER (WHERE customer_id IS NULL)
            FROM retail.order_items
        """).fetchone()
        if calendar_errors:
            raise ValueError("London calendar and stored business day differ")
        totals = conn.execute("""
            SELECT sum(quantity * unit_price),
                   coalesce(sum(quantity * unit_price) FILTER (WHERE action = 'cancel'), 0)
            FROM retail.order_items
        """).fetchone()
        normal_orders, = conn.execute("SELECT count(*) FROM retail.orders WHERE action = 'sale'").fetchone()
        sheets = dict(conn.execute("SELECT sheet_name, count(*) FROM retail.order_items GROUP BY sheet_name"))
        digest = sha256()
        for day, rows, cancelled, net_amount, cancel_amount, normal in daily:
            hash_line(digest, (day, rows, cancelled, decimal_text(net_amount), decimal_text(cancel_amount), normal))
        header_errors, timestamp_variants = conn.execute("""
            WITH item_headers AS (
                SELECT order_id, min(created_at) AS created_at, min(customer_id) AS customer_id,
                       min(action) AS action, count(DISTINCT created_at) AS timestamps
                FROM retail.order_items GROUP BY order_id
            )
            SELECT count(*) FILTER (WHERE
                       (o.created_at, o.customer_id, o.action) IS DISTINCT FROM
                       (i.created_at, i.customer_id, i.action)),
                   count(*) FILTER (WHERE i.timestamps > 1)
            FROM retail.orders o FULL JOIN item_headers i USING (order_id)
        """).fetchone()
        if header_errors:
            raise ValueError("orders differ from the earliest timestamp/item projection")
        actual.update(
            daily_d26_sha256=digest.hexdigest(), daily_buckets=len(daily),
            cancel_lines=sum(row[2] for row in daily), net_amount=decimal_text(totals[0]),
            cancel_amount=decimal_text(totals[1]), normal_orders=normal_orders,
            normal_order_days=sum(row[5] for row in daily), missing_customer_lines=missing_customers,
        )
        if expected["workbook_sha256"] != WORKBOOK_SHA256:
            raise ValueError("oracle uses a different workbook")
        if sheets != {sheet: data["accepted_rows"] for sheet, data in expected["sheets"].items()}:
            raise ValueError("oracle sheet row counts differ")
        mismatch = [key for key, value in actual.items() if expected["comparison"].get(key) != value]
        if mismatch:
            raise ValueError("oracle verification differs: " + ", ".join(mismatch))
        return {"status": "matched", "sheet_rows": sheets, "comparison": actual,
                "invoices_with_multiple_timestamps": timestamp_variants}


def load(conn, workbook, repo):
    workbook_sha = source_sha256(workbook)
    if workbook_sha != WORKBOOK_SHA256:
        raise ValueError("workbook does not match preserved Online Retail II XLSX")
    source = load_contract(repo / "sources/online_retail_ii.yaml")
    contract, definitions = load_retail_u01(source, repo / "sources/online_retail_ii.u01.yaml")
    with conn.transaction():
        conn.execute(f"SELECT pg_advisory_xact_lock({LOCK_SQL})")
        has_receipt, = conn.execute(
            "SELECT to_regclass('retail_source_admin.load_receipt') IS NOT NULL"
        ).fetchone()
        if has_receipt:
            existing = conn.execute(
                "SELECT source_sha256, receipt FROM retail_source_admin.load_receipt"
            ).fetchone()
            if existing is None or existing[0] != workbook_sha:
                raise ValueError("target lacks a matching Retail load receipt")
            return {"status": "already_loaded", **existing[1]}

        conn.execute(SCHEMA.read_text(encoding="utf-8"))
        conn.execute("""
            CREATE TEMP TABLE stage_items
                (LIKE retail.order_items INCLUDING DEFAULTS) ON COMMIT DROP
        """)
        sheet_rows = copy_source(conn, workbook, contract, ZoneInfo(definitions["timezone_for_calendar"]))
        if set(sheet_rows) != set(contract["input"]["format"]["sheets"]):
            raise ValueError("expected rows in both declared Retail sheets")
        if source_sha256(workbook) != workbook_sha:
            raise ValueError("workbook changed during load")
        populate_source(conn)
        tables = key_receipt(conn)
        if tables["order_items"]["rows"] != sum(sheet_rows.values()):
            raise ValueError("source and database item counts differ")
        receipt = {"source_sha256": workbook_sha, "sheet_rows": sheet_rows, "tables": tables}
        conn.execute("INSERT INTO retail_source_admin.load_receipt (source_sha256, receipt) VALUES (%s, %s)",
                     (workbook_sha, Jsonb(receipt)))
    return {"status": "loaded", **receipt}


def prepare_simulation(conn):
    wal, tracking = conn.execute("""
        SELECT current_setting('wal_level'), current_setting('track_commit_timestamp')
    """).fetchone()
    if (wal, tracking) != ("logical", "on"):
        raise ValueError("D-22 requires wal_level=logical and track_commit_timestamp=on")
    with conn.transaction():
        if conn.execute("SELECT source_sha256 FROM retail_source_admin.load_receipt").fetchone() != (
            WORKBOOK_SHA256,
        ):
            raise ValueError("D-22 requires the Retail load receipt")
        subjects = conn.execute("""
            SELECT ordinal, customer_id FROM retail_source_admin.simulation_subjects ORDER BY ordinal
        """).fetchall()
        if subjects:
            return dict(subjects)
        customers = conn.execute("""
            SELECT c.customer_id FROM retail.customers c
            WHERE c.data_origin = 'real' AND EXISTS (
                SELECT FROM retail.orders o WHERE o.customer_id = c.customer_id AND o.paid_at IS NOT NULL
            )
            ORDER BY c.customer_id COLLATE "C" LIMIT 3
        """).fetchall()
        if len(customers) != 3:
            raise ValueError("D-22 requires three observed customers with normal invoices")
        subjects = [(index, key) for index, (key,) in enumerate(customers, 1)]
        with conn.cursor() as cursor:
            cursor.executemany(
                "INSERT INTO retail_source_admin.simulation_subjects VALUES (%s, %s)", subjects
            )
        return dict(subjects)


def apply_change(conn, step, customer, before, after):
    op = "DELETE" if after is None else "UPDATE"
    with conn.transaction():
        previous = conn.execute("""
            SELECT customer_id, op, tier FROM retail_source_admin.simulation_changes WHERE step = %s
        """, (step,)).fetchone()
        if previous is not None:
            if previous != (customer, op, after):
                raise ValueError(f"D-22 step {step} journal differs from the plan")
            return
        conn.execute(
            "SELECT pg_logical_emit_message(true, %s::text, %s::text)",
            (WAL_PREFIX, json.dumps({"customer_id": customer, "op": op, "data_origin": ORIGIN})),
        )
        if op == "DELETE":
            written = conn.execute(
                "DELETE FROM retail.customers WHERE customer_id = %s AND tier = %s",
                (customer, before),
            )
        else:
            written = conn.execute("""
                UPDATE retail.customers SET tier = %s, data_origin = %s
                WHERE customer_id = %s AND tier IS NOT DISTINCT FROM %s
            """, (after, ORIGIN, customer, before))
        if written.rowcount != 1:
            raise ValueError(f"D-22 step {step} expected prior customer state is absent")
        conn.execute("""
            INSERT INTO retail_source_admin.simulation_changes
                (step, customer_id, op, tier, xid, data_origin)
            VALUES (%s, %s, %s, %s, pg_current_xact_id()::xid::text, %s)
        """, (step, customer, op, after, ORIGIN))


def record_commit_times(conn):
    # This transaction also recovers an interruption between mutation and log export.
    with conn.transaction():
        conn.execute("""
            UPDATE retail_source_admin.simulation_changes
            SET committed_at = pg_xact_commit_timestamp(xid::xid)
            WHERE committed_at IS NULL
        """)
        if conn.execute("""
            SELECT EXISTS (SELECT FROM retail_source_admin.simulation_changes WHERE committed_at IS NULL)
        """).fetchone()[0]:
            raise ValueError("PostgreSQL commit timestamp unavailable for a recorded D-22 change")


def simulate(conn, through):
    conn.execute(f"SELECT pg_advisory_lock({LOCK_SQL})")
    try:
        subjects = prepare_simulation(conn)
        record_commit_times(conn)
        for step, (subject, before, after) in enumerate(STEPS[:through], 1):
            apply_change(conn, step, subjects[subject], before, after)
            record_commit_times(conn)
        return conn.execute("""
            SELECT jsonb_build_object(
                'step', step, 'customer_id', customer_id, 'op', op, 'tier', tier,
                'xid', xid::bigint, 'data_origin', data_origin, 'committed_at', committed_at
            )
            FROM retail_source_admin.simulation_changes ORDER BY step
        """).fetchall()
    finally:
        conn.execute(f"SELECT pg_advisory_unlock({LOCK_SQL})")


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--database", required=True, help="expected database name in ELP_RETAIL_SOURCE_DSN")
    commands = parser.add_subparsers(dest="command", required=True)
    load_parser = commands.add_parser("load")
    load_parser.add_argument("--workbook", required=True, type=Path)
    load_parser.add_argument("--repo", required=True, type=Path, help="v21.14 archive root")
    verify_parser = commands.add_parser("verify")
    verify_parser.add_argument("--oracle", required=True, type=Path)
    sim_parser = commands.add_parser("simulate")
    sim_parser.add_argument("--through", type=int, choices=range(1, len(STEPS) + 1), default=len(STEPS))
    args = parser.parse_args()

    with psycopg.connect(os.environ["ELP_RETAIL_SOURCE_DSN"], autocommit=True) as conn:
        if conn.execute("SELECT current_database()").fetchone()[0] != args.database:
            parser.error("database name does not match the explicitly selected target")
        conn.execute("SET TIME ZONE 'UTC'")
        conn.execute("SET DateStyle TO 'ISO, YMD'")
        if args.command == "load":
            result = load(conn, args.workbook, args.repo)
        elif args.command == "verify":
            result = verify(conn, json.loads(args.oracle.read_text(encoding="utf-8")))
        else:
            result = [entry for entry, in simulate(conn, args.through)]
        print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
