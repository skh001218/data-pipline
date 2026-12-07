"""Read-only I1-03 receipt selection and immutable Iceberg snapshot reads."""
from datetime import date, datetime, timezone
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import re
from uuid import UUID

REVISION = "8dc73e056d0abab958b2095d8dbe68fce15a211d"
SOURCE = "online_retail_ii"
KEYS = {"orders": ("order_id",), "order_items": ("order_id", "line_no"),
        "customers": ("customer_id",), "products": ("product_id",)}
COLUMNS = {
    "orders": ("order_id", "customer_id", "created_at", "paid_at", "action", "data_origin"),
    "order_items": ("order_id", "line_no", "event_id", "product_id", "customer_id",
                    "created_at", "event_date", "action", "quantity", "unit_price",
                    "description", "country", "sheet_name", "xlsx_row", "data_origin"),
    "customers": ("customer_id", "tier", "data_origin"),
    "products": ("product_id",),
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def encode(value):
    def fallback(item):
        if isinstance(item, (date, Decimal)):
            return str(item) if isinstance(item, Decimal) else item.isoformat()
        raise TypeError(type(item).__name__)

    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False,
                      default=fallback)


def digest(value):
    return sha256(encode(value).encode()).hexdigest()


def hexhash(value):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def generation(dag_id, run_id):
    return "airflow:" + digest([dag_id, run_id])


def timestamp(raw):
    value = raw if isinstance(raw, datetime) else datetime.fromisoformat(raw)
    require(value.utcoffset() is not None, "Retail timestamp requires an offset")
    return value.astimezone(timezone.utc)


def lsn(raw):
    require(isinstance(raw, str) and re.fullmatch(r"[0-9A-F]{1,8}/[0-9A-F]{1,8}", raw),
            "invalid canonical PostgreSQL LSN")
    high, low = raw.split("/")
    return int(high, 16) * 2**32 + int(low, 16)


def image(table, row):
    if row is None:
        return None
    require(set(row) == set(COLUMNS[table]), "Retail image columns differ")
    row = dict(row)
    for column in KEYS[table]:
        value = row[column]
        require(type(value) is int and value > 0 if column == "line_no"
                else isinstance(value, str) and bool(value), "invalid Retail key")
    for column in ("created_at", "paid_at"):
        if row.get(column) is not None:
            row[column] = timestamp(row[column]).isoformat()
    if table == "order_items":
        for column in ("quantity", "unit_price"):
            raw = row[column]
            require(isinstance(raw, (int, str, Decimal)) and not isinstance(raw, bool),
                    "Retail numeric image requires an exact value")
            num = Decimal(raw)
            require(num.is_finite(), "Retail numeric image is not finite")
            row[column] = str(num)
    return row


def key(table, row):
    return encode([row[column] for column in KEYS[table]])


class Files:
    """Read producer-owned, immutable files selected by the exact Airflow generation."""

    def __init__(self, directory):
        self.directory = Path(directory)
        require(self.directory.is_absolute(), "receipt directory must be absolute")

    def _bytes(self, name):
        import os
        import stat

        path = self.directory / name
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as file:
            require(stat.S_ISREG(os.fstat(file.fileno()).st_mode), "receipt must be a regular file")
            return file.read()

    def receipt(self, ref):
        require(re.fullmatch(r"airflow:[0-9a-f]{64}", ref), "invalid receipt generation")
        return json.loads(self._bytes(ref.removeprefix("airflow:") + ".receipt.json"))

    def oracle(self, pin):
        raw = self._bytes(pin["generation"].removeprefix("airflow:") + ".oracle.json")
        require(sha256(raw).hexdigest() == pin["oracle_sha256"], "independent oracle hash differs")
        result = json.loads(raw, parse_float=Decimal)
        require(result["boundary"] == pin["boundary"], "independent oracle boundary differs")
        return result["models"]


class Iceberg:
    """Use a Dev-provisioned catalog with read-only catalog and object credentials."""

    def __init__(self, catalog):
        self.catalog = catalog

    def open_pin(self, pin, binding):
        table = self.catalog.load_table(binding["table"])
        require(str(table.metadata.table_uuid) == binding["uuid"], "Bronze UUID differs")
        snap = table.snapshot_by_id(pin["id"])
        require(snap is not None and snap.parent_snapshot_id == pin["parent"],
                "Bronze snapshot or parent differs")
        return table, snap

    def rows(self, pin, binding, *, capture_run_id=None, summary=None):
        table, snap = self.open_pin(pin, binding)
        require(all(snap.summary.get(k) == v for k, v in (summary or {}).items()),
                "Bronze snapshot summary differs")
        filters = {}
        if capture_run_id is not None:
            from pyiceberg.expressions import EqualTo

            filters["row_filter"] = EqualTo("capture_run_id", capture_run_id)
        with table.scan(snapshot_id=pin["id"], **filters).to_arrow_batch_reader() as reader:
            for batch in reader:
                yield from batch.to_pylist()

    def ancestor(self, newer, older, binding):
        table, snap = self.open_pin(newer, binding)
        while snap is not None:
            if snap.snapshot_id == older["id"]:
                return snap.parent_snapshot_id == older["parent"]
            parent = snap.parent_snapshot_id
            snap = table.snapshot_by_id(parent) if parent is not None else None
        return False


ENTITY_TABLES = {"orders", "customers", "products"}
ENTITY_FORMAT = "entity-pgoutput-v1"
PIN_FORMAT = "i1-04-retail-live-pin/1"
CUT_FORMAT = "i1-04-retail-certified-cut/1"
EMPTY = sha256().hexdigest()


def snapshot_id(pin):
    require(type(pin["id"]) is int and pin["id"] > 0
            and (pin["parent"] is None or type(pin["parent"]) is int and pin["parent"] > 0),
            "invalid Bronze snapshot coordinates")


def validate_binding(binding):
    entity = binding["entity_capture"]
    require(binding["revision"] == REVISION and binding["source_id"] == SOURCE
            and binding["schema_version"] == 2
            and hexhash(binding["config_sha256"]) and binding["system_id"].isdigit()
            and binding["database"] and type(binding["database_oid"]) is int
            and binding["database_oid"] > 0 and binding["catalog_id"]
            and set(binding["relations"]) == {f"retail.{name}" for name in KEYS}
            and all(type(v) is int and v > 0 for v in binding["relations"].values())
            and entity["plugin"] == "pgoutput" and entity["replica_identity"] == "full"
            and entity["slot"] and entity["publication"]
            and type(entity["publication_oid"]) is int and entity["publication_oid"] > 0
            and entity["relations"] == sorted(ENTITY_TABLES)
            and binding["item_capture"] == {"table": "retail.order_items", "watermark": "ingest_at",
                                             "overlap_seconds": 900}
            and type(binding["baseline_id"]) is int and binding["baseline_id"] > 0
            and binding["attempt_id"] and hexhash(binding["baseline_sha256"]),
            "Dev Retail binding incomplete")
    lsn(binding["snapshot_lsn"])
    require(set(binding["iceberg"]) == {"baseline", "entity", "item"}
            and all(UUID(p["uuid"]).int != 0 and "." in p["table"]
                    for p in binding["iceberg"].values()), "Dev Bronze table binding incomplete")


def validate_cut(cut, binding):
    require(cut["binding_id"] == digest(binding) and hexhash(cut["source_handoff_sha256"]),
            "source cut binding or handoff hash differs")
    base, entity, item = (cut[name] for name in ("baseline", "entity", "item"))
    snapshot_id(base)
    require(base["id"] == binding["baseline_id"] and base["attempt_id"] == binding["attempt_id"]
            and base["lsn"] == binding["snapshot_lsn"] and digest(base) == binding["baseline_sha256"]
            and set(base["tables"]) == set(KEYS)
            and hexhash(base["snapshot_sha256"]) and hexhash(base["exported_snapshot_sha256"])
            and base["mvcc"], "I1-03 baseline differs")
    require(all(type(p["rows"]) is int and p["rows"] >= 0 and hexhash(p["sha256"])
                and hexhash(p["payload_sha256"]) for p in base["tables"].values()),
            "I1-03 baseline proof incomplete")
    last, parent, seen = base["lsn"], None, set()
    for batch in entity["batches"]:
        snapshot_id(batch)
        require(batch["format"] == ENTITY_FORMAT and batch["start"] == last
                and lsn(batch["end"]) > lsn(last) and batch["parent"] == parent
                and batch["id"] not in seen and hexhash(batch["sha256"])
                and type(batch["rows"]) is int and batch["rows"] > 0,
                "I1-03 entity CDC chain differs")
        last, parent = batch["end"], batch["id"]
        seen.add(parent)
    require(entity["checkpoint_lsn"] == entity["ack_lsn"] == last,
            "I1-03 entity checkpoint and ACK differ")
    require(timestamp(item["watermark"]) >= timestamp(base["item_watermark"])
            and hexhash(item["sha256"]) and type(item["rows"]) is int and item["rows"] >= 0
            and (item["snapshot"] is None) == (item["rows"] == 0),
            "I1-03 item proof incomplete")
    if item["snapshot"] is not None:
        snapshot_id(item["snapshot"])
    else:
        require(item["sha256"] == EMPTY, "empty item proof differs")
    require(cut["boundary"] == digest([cut["binding_id"], base, entity, item]),
            "I1-03 canonical boundary differs")
    require(set(cut["source_state"]) == set(KEYS)
            and all(type(p["rows"]) is int and p["rows"] >= 0 and hexhash(p["sha256"])
                    for p in cut["source_state"].values()), "same-cut source proof incomplete")


def validate(pin, binding, dag_id, run_id, start, end):
    require(pin["generation"] == generation(dag_id, run_id)
            and (pin["dag_id"], pin["run_id"]) == (dag_id, run_id)
            and timestamp(pin["interval_start"]) == start and timestamp(pin["interval_end"]) == end
            and start < end, "Retail receipt belongs to another run or interval")
    require(pin["format"] == PIN_FORMAT and pin["binding"] == binding
            and hexhash(pin["certified_cut_sha256"]) and hexhash(pin["oracle_sha256"]),
            "Retail run receipt binding differs")
    validate_cut(pin, binding)


def relation(row, binding, path, capture_id):
    table = row["source_table"].removeprefix("retail.")
    require(table in KEYS and row["source_table"] == f"retail.{table}"
            and row["capture_path"] == path and row["source_id"] == SOURCE
            and row["config_sha256"] == binding["config_sha256"]
            and row["capture_run_id"] == capture_id, "Bronze row binding differs")
    return table


def baseline_rows(reader, binding, base):
    for row in reader.rows(base, binding["iceberg"]["baseline"], summary={
            "elp.retail.attempt": base["attempt_id"], "elp.retail.lsn": base["lsn"]}):
        table = relation(row, binding, "snapshot", base["lsn"])
        payload = image(table, json.loads(row["payload"]))
        require(row["payload"] == encode(payload) and row["key"] == key(table, payload)
                and row["data_origin"] == payload.get("data_origin", "real") == "real",
                "baseline payload differs from native image")
        yield table, row["key"], row["payload"]


def entity_rows(reader, binding, cut):
    seen = set()
    for batch in cut["entity"]["batches"]:
        rows = list(reader.rows(batch, binding["iceberg"]["entity"],
                    capture_run_id=batch["start"], summary={
                        "elp.retail.format": ENTITY_FORMAT,
                        "elp.retail.attempt": cut["baseline"]["attempt_id"],
                        "elp.retail.start": batch["start"], "elp.retail.end": batch["end"],
                        "elp.retail.sha256": batch["sha256"],
                    }))
        checksum = sha256()
        for raw in sorted(map(encode, rows)):
            checksum.update(raw.encode() + b"\n")
        require(len(rows) == batch["rows"] and checksum.hexdigest() == batch["sha256"],
                "entity pin row count or digest differs")
        rows.sort(key=lambda row: (lsn(row["end_lsn"]), row["ordinal"]))
        require(rows[-1]["end_lsn"] == batch["end"], "entity pin end differs")
        last_end, ordinal, xid, instant = lsn(batch["start"]), 0, None, None
        for row in rows:
            table = relation(row, binding, "cdc", batch["start"])
            end = lsn(row["end_lsn"])
            change = lsn(row["change_lsn"])
            committed = timestamp(row["committed_at"])
            if end != last_end:
                require(end > last_end, "entity transaction regressed")
                last_end, ordinal, xid, instant = end, 0, row["xid"], committed
            ordinal += 1
            identity = (change, table, row["key"])
            require(table in ENTITY_TABLES and type(row["ordinal"]) is int
                    and row["ordinal"] == ordinal and 0 < change < end
                    and type(xid) is int and xid > 0 and row["xid"] == xid
                    and committed == instant and identity not in seen,
                    "entity transaction identity or metadata differs")
            seen.add(identity)
            before, after = (image(table, json.loads(row[k])) if row[k] is not None else None
                             for k in ("before", "after"))
            op, origin = row["op"], row["data_origin"]
            require((op, before is not None, after is not None) in {
                ("INSERT", False, True), ("UPDATE", True, True), ("DELETE", True, False)}
                and all(v is None or v[KEYS[table][0]] == row["key"] for v in (before, after)),
                "entity operation or primary key differs")
            if origin == "simulated_change":
                require(table == "customers" and op in {"UPDATE", "DELETE"}
                        and row["provenance"] == "elp_b4_origin"
                        and (after is None or after["data_origin"] == origin
                             and isinstance(after["tier"], str) and after["tier"] not in {"", "unknown"}),
                        "D-22 attribution differs")
            else:
                require(origin == "real" and row["provenance"] ==
                        ("source_relation" if table == "products" else "source_row")
                        and all(v is None or v.get("data_origin", "real") == "real" for v in (before, after))
                        and (table != "customers" or all(v is None or v["tier"] is None
                                                         for v in (before, after))),
                        "native entity provenance differs")
            yield row, table, before, after


def item_rows(reader, binding, cut):
    item = cut["item"]
    table_binding = binding["iceberg"]["item"]
    if item["snapshot"] is None:
        table = reader.catalog.load_table(table_binding["table"])
        require(str(table.metadata.table_uuid) == table_binding["uuid"], "empty item table UUID differs")
        return
    # Append-only native table. Hash all selected payloads in canonical key order.
    raw_rows = []
    keys, events = set(), set()
    for row in reader.rows(item["snapshot"], table_binding):
        run = row["capture_run_id"]
        require(isinstance(run, str) and run and relation(row, binding, "incremental", run) == "order_items",
                "item capture run or table differs")
        payload = json.loads(row["payload"])
        ingest = timestamp(payload.pop("ingest_at"))
        require(row["ingest_at"] == ingest < timestamp(item["watermark"])
                and row["data_origin"] == payload["data_origin"] == "real"
                and all(row[k] == payload[k] for k in ("order_id", "line_no", "event_id"))
                and row["created_at"] == timestamp(payload["created_at"])
                and row["event_date"].isoformat() == payload["event_date"],
                "native item coordinates, times or origin differ")
        canonical = image("order_items", payload)
        item_key = key("order_items", canonical)
        event = payload["event_id"]
        require(item_key not in keys and event not in events, "duplicate item key or event")
        keys.add(item_key)
        events.add(event)
        raw_rows.append((item_key, encode([item_key, canonical, ingest.isoformat()]), canonical))
    checksum = sha256()
    for _, raw, payload in sorted(raw_rows):
        checksum.update(raw.encode() + b"\n")
        yield payload
    require(len(raw_rows) == item["rows"] and checksum.hexdigest() == item["sha256"],
            "item pin row count or digest differs")
