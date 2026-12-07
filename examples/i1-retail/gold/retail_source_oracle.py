"""Independent Retail source reconstruction from workbook and source-side journals."""

from collections import Counter, defaultdict
from datetime import datetime, timezone
from decimal import Decimal, Inexact, localcontext
from hashlib import sha256
import json
import sqlite3
from xml.etree.ElementTree import iterparse
from zipfile import ZipFile

from retail_oracle import (LONDON, REVISION, SHEETS, decimal_text, digest_record, london_time, number,
                           workbook_hash, workbook_parts)

KEYS = {"orders": ("order_id",), "order_items": ("order_id", "line_no"),
        "customers": ("customer_id",), "products": ("product_id",)}
SIMULATED = "simulated_change"
FIELDS = {"Invoice", "StockCode", "Description", "Quantity", "InvoiceDate",
          "Price", "Customer ID", "Country"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def utc(value):
    parsed = datetime.fromisoformat(value)
    require(parsed.utcoffset() is not None, "source time requires an offset")
    return parsed.astimezone(timezone.utc).isoformat()


def row_key(table, row):
    return canonical([row[column] for column in KEYS[table]])


def pg_numeric(cell):
    # PostgreSQL numeric stores nonnegative scale and discards the sign of zero.
    value = Decimal(format(number(cell), "f"))
    return str(value if value else value.copy_abs())


def worksheet(stream, shared):
    """Read all eight contract fields directly from worksheet XML."""
    ns = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
    parent = None
    columns = None
    last = 0
    for event, element in iterparse(stream, events=("start", "end")):
        if event == "start" and element.tag == ns + "sheetData":
            parent = element
        if event != "end" or element.tag != ns + "row":
            continue
        physical = int(element.attrib["r"])
        require(physical > last, "duplicate or unordered workbook row")
        last = physical
        fields = {}
        for cell in element.findall(ns + "c"):
            column = cell.attrib["r"].rstrip("0123456789")
            field = column if columns is None else columns.get(column)
            if field is None:
                continue
            require(field not in fields and cell.find(ns + "f") is None,
                    "duplicate or formula workbook field")
            kind = cell.get("t", "n")
            value = cell.findtext(ns + "v", "")
            if kind == "s":
                value = shared[int(value)]
            elif kind == "inlineStr":
                value = "".join(part.text or "" for part in cell.iter(ns + "t"))
            fields[field] = (value, kind)
        if columns is None:
            columns = {col: value for col, (value, _) in fields.items() if value in FIELDS}
            require(physical == 1 and len(columns) == len(FIELDS)
                    and set(columns.values()) == FIELDS, "workbook header differs")
        else:
            yield physical, fields
        parent.remove(element)
    require(columns is not None, "workbook sheet is empty")


class SourceState:
    def __init__(self, conn):
        self.conn = conn
        conn.execute("""CREATE TABLE state (
            relation TEXT, key TEXT, ordering TEXT, payload TEXT,
            PRIMARY KEY (relation, key)) WITHOUT ROWID""")
        conn.execute("CREATE INDEX source_ordering ON state (relation, ordering)")

    def get(self, table, key):
        found = self.conn.execute("SELECT payload FROM state WHERE relation=? AND key=?",
                                  (table, key)).fetchone()
        return found[0] if found else None

    def insert(self, table, row, *, dimension=False):
        key = row_key(table, row)
        ordering = f'{row["line_no"]:020d}' if table == "order_items" else row[KEYS[table][0]]
        if dimension:
            statement = "INSERT INTO state VALUES (?,?,?,?) ON CONFLICT(relation,key) DO NOTHING"
        else:
            statement = "INSERT INTO state VALUES (?,?,?,?)"
        try:
            self.conn.execute(statement, (table, key, ordering, canonical(row)))
        except sqlite3.IntegrityError as exc:
            raise ValueError(f"duplicate source key in {table}") from exc

    def rows(self, table, order="key"):
        statement = {
            "key": "SELECT key, payload FROM state WHERE relation=? ORDER BY key",
            "ordering": "SELECT key, payload FROM state WHERE relation=? ORDER BY ordering",
        }[order]
        return self.conn.execute(statement, (table,))

    def apply(self, table, op, old, new):
        require((op, old is not None, new is not None) in {
            ("INSERT", False, True), ("UPDATE", True, True), ("DELETE", True, False)},
            "invalid source journal operation or images")
        if old is not None:
            key = row_key(table, old)
            require(self.get(table, key) == canonical(old), f"source before image differs in {table}")
            self.conn.execute("DELETE FROM state WHERE relation=? AND key=?", (table, key))
        if new is not None:
            self.insert(table, new)

    def proof(self):
        result = {}
        for table in KEYS:
            checksum, count = sha256(), 0
            for key, payload in self.rows(table):
                checksum.update((canonical([key, payload]) + "\n").encode())
                count += 1
            result[table] = {"rows": count, "sha256": checksum.hexdigest()}
        return result

    def baseline_proof(self):
        result, values = {}, sha256()
        for table in KEYS:
            keys, payloads, count = sha256(), sha256(), 0
            for _, payload in self.rows(table, "ordering"):
                row = json.loads(payload)
                if table == "order_items":
                    fields = (row["line_no"], row["order_id"], row["event_id"])
                    digest_record(values, row["line_no"], row["product_id"], row["customer_id"] or "",
                                  row["action"], datetime.fromisoformat(row["created_at"])
                                  .isoformat(timespec="microseconds")[:-6], row["event_date"],
                                  decimal_text(Decimal(row["quantity"])),
                                  decimal_text(Decimal(row["unit_price"])), row["sheet_name"],
                                  row["xlsx_row"])
                else:
                    fields = (row[KEYS[table][0]],)
                digest_record(keys, *fields)
                payloads.update(sha256(payload.encode()).digest())
                count += 1
            result[table] = dict(rows=count, sha256=keys.hexdigest(),
                                 payload_sha256=payloads.hexdigest())
        return result, values.hexdigest()

    def load_workbook(self, path, expected_sha):
        require(workbook_hash(path) == expected_sha, "frozen workbook hash differs")
        headers, totals = {}, {}
        line = 0
        with ZipFile(path) as book:
            date1904, parts, shared = workbook_parts(book)
            for sheet in SHEETS:
                first = line
                with book.open(parts[sheet]) as stream:
                    for physical, fields in worksheet(stream, shared):
                        line += 1
                        invoice, product = (fields[name][0] for name in ("Invoice", "StockCode"))
                        require(invoice.strip() and product.strip(), "workbook required key is blank")
                        raw_customer = fields.get("Customer ID", ("", ""))[0]
                        customer = sha256(raw_customer.encode()).hexdigest() if raw_customer else None
                        local, instant = london_time(fields["InvoiceDate"], date1904)
                        stamp = instant.isoformat()
                        cancelled = invoice[0] in "Cc"
                        action = "cancel" if cancelled else "sale"
                        row = dict(order_id=invoice, line_no=line,
                                   event_id=sha256(f"{expected_sha}:{line}".encode()).hexdigest(),
                                   product_id=product, customer_id=customer, created_at=stamp,
                                   event_date=local.date().isoformat(), action=action,
                                   quantity=pg_numeric(fields["Quantity"]), unit_price=pg_numeric(fields["Price"]),
                                   description=fields.get("Description", ("", ""))[0] or None,
                                   country=fields.get("Country", ("", ""))[0] or None,
                                   sheet_name=sheet, xlsx_row=physical, data_origin="real")
                        self.insert("order_items", row)
                        self.insert("products", {"product_id": product}, dimension=True)
                        if customer is not None:
                            self.insert("customers", dict(customer_id=customer, tier=None,
                                                          data_origin="real"), dimension=True)
                        old = headers.get(invoice)
                        if old is not None:
                            require(old["customer_id"] == customer, "workbook invoice customer differs")
                        if old is None or instant < datetime.fromisoformat(old["created_at"]):
                            headers[invoice] = dict(order_id=invoice, customer_id=customer,
                                                    created_at=stamp, paid_at=None if cancelled else stamp,
                                                    action=action, data_origin="real")
                totals[sheet] = dict(physical_rows=line - first, accepted_rows=line - first)
        for row in headers.values():
            self.insert("orders", row)
        require(workbook_hash(path) == expected_sha, "workbook changed while it was read")
        return totals

    def models(self, history):
        days = defaultdict(lambda: [0, 0, Decimal(0), Decimal(0), set()])
        with localcontext() as context:
            # Two PostgreSQL numeric operands and summation across a bigint row count.
            context.prec = 300_000
            context.traps[Inexact] = True
            for _, payload in self.rows("order_items"):
                row = json.loads(payload)
                london_day = datetime.fromisoformat(row["created_at"]).astimezone(LONDON).date().isoformat()
                cancelled = row["order_id"][0] in "Cc"
                require(row["event_date"] == london_day and row["action"] == ("cancel" if cancelled else "sale"),
                        "source item date or cancellation differs")
                day = days[london_day]
                amount = Decimal(row["quantity"]) * Decimal(row["unit_price"])
                day[0] += 1
                day[2] += amount
                if cancelled:
                    day[1] += 1
                    day[3] += amount
                else:
                    day[4].add(row["order_id"])
        daily = [[day, [n, c, decimal_text(net), decimal_text(cancel), len(normal)]]
                 for day, (n, c, net, cancel, normal) in sorted(days.items())]
        tiers, counts = [], Counter()
        for _, payload in self.rows("orders"):
            row = json.loads(payload)
            if row["action"] != "sale":
                continue
            paid = datetime.fromisoformat(row["paid_at"])
            tier, start, end, tier_origin = "unknown", None, None, None
            for lower, upper, label in history.get(row["customer_id"], ()):
                if lower <= paid and (upper is None or paid < upper):
                    tier, start, end, tier_origin = label, lower.isoformat(), (
                        upper.isoformat() if upper else None), SIMULATED
                    break
            counts[tier] += 1
            tiers.append([row["order_id"], [paid.isoformat(), tier, start, end,
                                           row["data_origin"], tier_origin, SIMULATED]])
        return dict(daily_sales=daily, order_tier=tiers,
                    orders_by_tier=[[tier, [count, SIMULATED]] for tier, count in sorted(counts.items())])

    def d22(self, changes, *, production):
        """Replay the independent simulator log and retain its half-open versions."""
        plan = ((1, "basic"), (1, "plus"), (1, "premium"), (1, None), (2, "basic"))
        subjects = []
        if production and changes:
            orders = (json.loads(payload) for _, payload in self.rows("orders"))
            with_paid = {row["customer_id"] for row in orders if row["paid_at"] is not None}
            subjects = [row for row in sorted(with_paid - {None}) if
                        self.get("customers", canonical([row])) is not None][:3]
            require(len(changes) <= len(plan) and len(subjects) == 3, "D-22 plan scope differs")
        events, transitions, prior_time, xids = defaultdict(list), [], None, set()
        for step, change in enumerate(changes, 1):
            customer, tier, xid = change["customer_id"], change["tier"], change["xid"]
            instant = datetime.fromisoformat(utc(change["committed_at"]))
            op = "DELETE" if tier is None else "UPDATE"
            require(type(change["step"]) is int and change["step"] == step
                    and change["op"] == op and change["data_origin"] == SIMULATED
                    and type(xid) is int and xid > 0 and xid not in xids
                    and (tier is None or isinstance(tier, str) and tier and tier != "unknown")
                    and (prior_time is None or prior_time < instant), "D-22 change sequence differs")
            if production:
                subject, expected = plan[step - 1]
                require((customer, tier) == (subjects[subject - 1], expected), "D-22 simulator plan differs")
            raw = self.get("customers", canonical([customer]))
            require(raw is not None, "D-22 subject missing in independent source")
            old = json.loads(raw)
            new = dict(old, tier=tier, data_origin=SIMULATED) if tier else None
            self.apply("customers", op, old, new)
            transitions.append((xid, instant.isoformat(), customer, op, old, new))
            events[customer].append((instant, tier))
            prior_time = instant
            xids.add(xid)
        history = {}
        for customer, versions in events.items():
            history[customer] = [(start, versions[i + 1][0] if i + 1 < len(versions) else None, tier)
                                 for i, (start, tier) in enumerate(versions) if tier is not None]
        return transitions, history


def verify_baseline(state, sheets, evidence, book_sha):
    require(evidence["revision"] == REVISION and evidence["workbook_sha256"] == book_sha
            and evidence["sheets"] == sheets and all(v == 0 for v in evidence["exclusions"].values()),
            "I1-02 workbook evidence differs")
    baseline, values = state.baseline_proof()
    daily = state.models({})["daily_sales"]
    d26 = sha256()
    for day, row in daily:
        digest_record(d26, day, *row)
    observed = {table: {k: v for k, v in proof.items() if k != "payload_sha256"}
                for table, proof in baseline.items()}
    observed.update(item_values_sha256=values, daily_d26_sha256=d26.hexdigest(),
                    daily_buckets=len(daily))
    expected = evidence["comparison"]
    require(all(value == expected[key] for key, value in observed.items()) and
            baseline["order_items"]["rows"] == evidence["physical_rows"] == evidence["accepted_rows"],
            "I1-02 independent workbook key, item or D-26 proof differs")
    return baseline, observed
