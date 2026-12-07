#!/usr/bin/env python3
"""Independent I1-02 workbook oracle. Stdlib only and aggregate-only output."""

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, getcontext
from functools import lru_cache
from hashlib import file_digest, sha256
import json
from pathlib import Path
import posixpath
import re
import subprocess
from xml.etree import ElementTree as ET
from xml.parsers import expat
from zipfile import ZipFile
from zoneinfo import ZoneInfo


REVISION = "8dc73e056d0abab958b2095d8dbe68fce15a211d"
SHEETS = ("Year 2009-2010", "Year 2010-2011")
COLUMNS = {"Invoice", "StockCode", "InvoiceDate", "Quantity", "Price", "Customer ID"}
LONDON = ZoneInfo("Europe/London")
BOOK_SHA256 = "bcbe73b35f5b7babf197fb0cb983a11f5d9ff929078d4aa53d171b1f2df2e980"
getcontext().prec = 50


def workbook_hash(path):
    with path.open("rb") as source:
        return file_digest(source, "sha256").hexdigest()


def local_name(tag):
    return tag.rsplit("}", 1)[-1]


def workbook_parts(book):
    tree = ET.fromstring(book.read("xl/workbook.xml"))
    properties = next((e for e in tree if local_name(e.tag) == "workbookPr"), None)
    date1904 = properties is not None and properties.get("date1904") in {"1", "true"}
    relatives = ET.fromstring(book.read("xl/_rels/workbook.xml.rels"))
    parts = {r.attrib["Id"]: r.attrib["Target"] for r in relatives}
    by_name = {}
    for sheet in tree.iter():
        if local_name(sheet.tag) == "sheet":
            sheet_id = next(value for key, value in sheet.attrib.items() if local_name(key) == "id")
            target = parts[sheet_id]
            by_name[sheet.attrib["name"]] = (
                target.lstrip("/") if target.startswith("/") else posixpath.join("xl", target)
            )
    strings = ET.fromstring(book.read("xl/sharedStrings.xml"))
    shared = [
        "".join((child.text or "") for node in item
                for child in ([node] if local_name(node.tag) == "t" else list(node))
                if local_name(child.tag) == "t")
        for item in strings
    ]
    return date1904, by_name, shared


def read_rows(stream, shared, on_row):
    """Stream the worksheet with Expat, retaining only selected cells of one row."""
    header = None
    row = {}
    row_number = None
    column = kind = field = None
    chunks = []
    taking_text = False

    def start(tag, attributes):
        nonlocal row, row_number, column, kind, chunks, taking_text, field
        if tag == "row":
            row = {}
            row_number = int(attributes["r"])
        elif tag == "c":
            column = attributes["r"].rstrip("0123456789")
            kind = attributes.get("t", "n")
            field = column if header is None else header.get(column)
            chunks = []
        elif tag in {"v", "t"} and field is not None:
            taking_text = True
        elif tag == "f" and field is not None:
            raise ValueError("unexpected formula in selected workbook column")

    def end(tag):
        nonlocal header, taking_text, field
        if tag in {"v", "t"}:
            taking_text = False
        elif tag == "c":
            if field is not None and chunks:
                value = "".join(chunks)
                row[field] = (shared[int(value)] if kind == "s" else value, kind)
            field = None
        elif tag == "row":
            if header is None:
                header = {col: val for col, (val, _) in row.items() if val in COLUMNS}
                if set(header.values()) != COLUMNS or len(header) != len(COLUMNS):
                    raise ValueError("workbook header mismatch")
            else:
                on_row(row_number, row)

    def characters(chunk):
        if taking_text:
            chunks.append(chunk)

    parser = expat.ParserCreate(namespace_separator="}")
    parser.StartElementHandler = lambda tag, attr: start(local_name(tag), attr)
    parser.EndElementHandler = lambda tag: end(local_name(tag))
    parser.CharacterDataHandler = characters
    parser.ParseFile(stream)
    if header is None:
        raise ValueError("worksheet has no header")


def number(cell):
    value, kind = cell
    if kind != "n":
        raise ValueError("numeric cell required")
    result = Decimal(value)
    if not result.is_finite():
        raise ValueError("finite number required")
    return result


@lru_cache(maxsize=65536)
def london_time(cell, date1904):
    serial = number(cell)
    if date1904:
        epoch = datetime(1904, 1, 1)
    elif serial < 60:
        epoch = datetime(1899, 12, 31)
    elif serial >= 61:
        epoch = datetime(1899, 12, 30)
    else:
        raise ValueError("Excel fictitious leap day")
    local = epoch + timedelta(microseconds=round(serial * 86_400_000_000))
    earlier = local.replace(tzinfo=LONDON, fold=0)
    later = local.replace(tzinfo=LONDON, fold=1)
    if earlier.utcoffset() != later.utcoffset():
        raise ValueError("London daylight-saving ambiguity or gap")
    return local, earlier.astimezone(timezone.utc)


def decimal_text(amount):
    if not amount:
        return "0"
    result = format(amount, "f")
    return result.rstrip("0").rstrip(".") if "." in result else result


def digest_record(digest, *fields):
    strings = tuple(map(str, fields))
    if any("\t" in val or "\n" in val or "\r" in val for val in strings):
        raise ValueError("unexpected separator in key material")
    digest.update(("\t".join(strings) + "\n").encode("utf-8"))


def digest_keys(keys):
    result = sha256()
    for key in sorted(keys):
        digest_record(result, key)
    return {"rows": len(keys), "sha256": result.hexdigest()}


@lru_cache(maxsize=10000)
def customer_key(customer):
    return sha256(customer.encode("utf-8")).hexdigest()


def scan_source(path):
    file_sha = workbook_hash(path)
    if file_sha != BOOK_SHA256:
        raise ValueError("workbook SHA-256 differs from the frozen I1-02 input")

    exclusions = Counter({"missing_required": 0, "unparsable_time": 0, "invalid_numeric": 0})
    flags = Counter()
    sheet_totals = {}
    orders, customers, products = set(), set(), set()
    order_items = sha256()
    item_values = sha256()
    line_number = accepted = 0
    daily = defaultdict(lambda: [0, 0, Decimal(0), Decimal(0), set()])

    def consume(xlsx_row, row):
        nonlocal line_number, accepted
        line_number += 1
        invoice = row.get("Invoice", ("", ""))[0]
        product = row.get("StockCode", ("", ""))[0]
        timestamp = row.get("InvoiceDate", ("", ""))
        if not invoice.strip() or not product.strip() or not timestamp[0].strip():
            exclusions["missing_required"] += 1
            return
        try:
            local, utc = london_time(timestamp, date1904)
        except (ValueError, InvalidOperation, OverflowError):
            exclusions["unparsable_time"] += 1
            return
        try:
            quantity = number(row.get("Quantity", ("", "")))
            price = number(row.get("Price", ("", "")))
        except (ValueError, InvalidOperation):
            exclusions["invalid_numeric"] += 1
            return

        accepted += 1
        customer = row.get("Customer ID", ("", ""))[0]
        actor = customer_key(customer) if customer else ""
        if customer:
            customers.add(actor)
        else:
            flags["customer_missing"] += 1
        flags["quantity_nonpositive"] += quantity <= 0
        flags["price_nonpositive"] += price <= 0
        orders.add(invoice)
        products.add(product)

        event_id = sha256(f"{file_sha}:{line_number}".encode("ascii")).hexdigest()
        digest_record(order_items, line_number, invoice, event_id)
        cancelled = invoice[0] in "Cc"
        digest_record(item_values, line_number, product, actor, "cancel" if cancelled else "sale",
                      utc.isoformat(timespec="microseconds")[:-6], local.date(),
                      decimal_text(quantity), decimal_text(price), sheet, xlsx_row)

        amount = quantity * price
        day = daily[local.date().isoformat()]
        day[0] += 1
        day[2] += amount
        if cancelled:
            day[1] += 1
            day[3] += amount
        else:
            day[4].add(invoice)

    with ZipFile(path) as workbook:
        date1904, sheet_paths, shared = workbook_parts(workbook)
        for sheet in SHEETS:
            before_rows, before_accepted = line_number, accepted
            with workbook.open(sheet_paths[sheet]) as stream:
                read_rows(stream, shared, consume)
            sheet_totals[sheet] = {
                "physical_rows": line_number - before_rows,
                "accepted_rows": accepted - before_accepted,
            }
    if workbook_hash(path) != file_sha:
        raise ValueError("workbook changed during the scan")

    daily_digest = sha256()
    for date, (rows, cancels, revenue, cancel_amount, normal) in sorted(daily.items()):
        digest_record(daily_digest, date, rows, cancels, decimal_text(revenue),
                      decimal_text(cancel_amount), len(normal))

    return {
        "revision": REVISION,
        "workbook_sha256": file_sha,
        "sheets": sheet_totals,
        "scope": {"first_local_day": min(daily), "last_local_day": max(daily)},
        "physical_rows": line_number,
        "accepted_rows": accepted,
        "exclusions": dict(exclusions),
        "retained_flags": dict(flags),
        "comparison": {
            "orders": digest_keys(orders),
            "order_items": {"rows": accepted, "sha256": order_items.hexdigest()},
            "customers": digest_keys(customers),
            "products": digest_keys(products),
            "item_values_sha256": item_values.hexdigest(),
            "daily_d26_sha256": daily_digest.hexdigest(),
            "daily_buckets": len(daily),
            "cancel_lines": sum(day[1] for day in daily.values()),
            "net_amount": decimal_text(sum(day[2] for day in daily.values())),
            "cancel_amount": decimal_text(sum(day[3] for day in daily.values())),
            "normal_orders": sum(invoice[0] not in "Cc" for invoice in orders),
            "normal_order_days": sum(len(day[4]) for day in daily.values()),
            "missing_customer_lines": flags["customer_missing"],
        },
    }


def read_database(container):
    sql = Path(__file__).with_name("readback.sql").read_text()
    invoke = [
        "docker", "exec", "-i", container, "sh", "-c",
        'PGOPTIONS="-c default_transaction_read_only=on" '
        'exec psql -X -w -qAt -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate -U "$POSTGRES_USER" -d "$POSTGRES_DB"',
    ]
    try:
        result = subprocess.run(invoke, input=sql, capture_output=True, text=True, timeout=180)
    except (OSError, subprocess.TimeoutExpired) as error:
        return {"status": "query_failed", "error_type": type(error).__name__}
    if result.returncode:
        state = re.search(r"(?m)^ERROR:\s+([0-9A-Z]{5})\s*$", result.stderr)
        return {
            "status": "query_failed",
            "exit_code": result.returncode,
            "sqlstate": state.group(1) if state else None,
        }
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError:
        return {"status": "query_failed", "error_type": "invalid_query_result"}


def compare(source, container):
    loaded = read_database(container)
    report = {
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "revision": REVISION,
        "workbook_sha256": source["workbook_sha256"],
        "container": container,
        "database_result": loaded,
    }
    if loaded["status"] != "compared":
        report["status"] = loaded["status"]
        return report, 2
    expected = source["comparison"]
    actual = loaded["comparison"]
    checks = {field: actual.get(field) == value for field, value in expected.items()}
    checks["comparison_fields"] = expected.keys() == actual.keys()
    checks.update({field: value == 0 for field, value in loaded["integrity"].items()})
    checks["read_only_repeatable_read"] = (
        loaded["transaction_read_only"] == "on"
        and loaded["transaction_isolation"] == "repeatable read"
    )
    report["checks"] = checks
    report["expected_for_mismatches"] = {
        field: value for field, value in expected.items() if not checks[field]
    }
    report["status"] = "pass" if all(checks.values()) else "mismatch"
    return report, 0 if report["status"] == "pass" else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    inputs = parser.add_mutually_exclusive_group(required=True)
    inputs.add_argument("--xlsx", type=Path)
    inputs.add_argument("--baseline", type=Path, help="aggregate JSON generated by --xlsx")
    parser.add_argument("--container",
                        help="compare with PostgreSQL in an explicitly named disposable Docker container")
    args = parser.parse_args()
    source = scan_source(args.xlsx) if args.xlsx else json.loads(args.baseline.read_text())
    if source["workbook_sha256"] != BOOK_SHA256 or source["revision"] != REVISION:
        raise ValueError("baseline version mismatch")
    report, code = compare(source, args.container) if args.container else (source, 0)
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return code


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        raise SystemExit(f"oracle error ({type(exc).__name__})") from None
