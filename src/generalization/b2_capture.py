"""Bounded v21 PostgreSQL capture candidate for a private Iceberg warehouse."""

import fcntl
import json
import os
import struct
from datetime import UTC, datetime, timedelta

import pyarrow as pa
from pyiceberg.catalog import load_catalog


NAMESPACE = "bronze"
LOG = (NAMESPACE, "rees46_app_events")
CDC = (NAMESPACE, "b2_shop_orders")
SLOT = "elp_b2_orders"
ORDERS = "b2.orders"
ORIGINS = {"real", "replay", "simulated_change"}
ORDER_COLUMNS = ("order_id", "status", "paid_at", "data_origin")
def full_identity_relation(source_table, columns, oids):
    schema, table = source_table.split(".")
    return (
        schema.encode() + b"\0" + table.encode() + b"\0f"
        + struct.pack("!H", len(columns))
        + b"".join(
            b"\1" + name.encode() + b"\0" + struct.pack("!Ii", oid, -1)
            for name, oid in zip(columns, oids, strict=True)
        )
    )


RELATION = full_identity_relation(ORDERS, ORDER_COLUMNS, (25, 25, 1184, 25))
PG_EPOCH = datetime(2000, 1, 1, tzinfo=UTC)
OVERLAP = timedelta(minutes=15)

COMMON = [
    pa.field("source_id", pa.string(), nullable=False),
    pa.field("source_table", pa.string(), nullable=False),
    pa.field("config_sha256", pa.string(), nullable=False),
    pa.field("capture_run_id", pa.string(), nullable=False),
    pa.field("capture_path", pa.string(), nullable=False),
    pa.field("data_origin", pa.string(), nullable=False),
]
LOG_SCHEMA = pa.schema(COMMON + [
    pa.field("event_id", pa.string(), nullable=False),
    pa.field("seq", pa.int64(), nullable=False),
    pa.field("created_at", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("payload", pa.string(), nullable=False),
])
CDC_SCHEMA = pa.schema(COMMON + [
    pa.field("end_lsn", pa.string(), nullable=False),
    pa.field("ordinal", pa.int32(), nullable=False),
    pa.field("xid", pa.int64()),
    pa.field("committed_at", pa.timestamp("us", tz="UTC")),
    pa.field("order_id", pa.string(), nullable=False),
    pa.field("op", pa.string(), nullable=False),
    pa.field("before", pa.string()),
    pa.field("after", pa.string()),
])


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def lsn_int(lsn):
    high, low = lsn.split("/")
    return (int(high, 16) << 32) | int(low, 16)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def catalog(root):
    return load_catalog(
        "elp_b2", type="sql", uri=f"sqlite:///{root / 'catalog.sqlite'}",
        warehouse=(root / "warehouse").as_uri(),
        **{"py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO"},
    )


def create_tables(root):
    cat = catalog(root)
    cat.create_namespace(NAMESPACE)
    cat.create_table(LOG, LOG_SCHEMA)
    cat.create_table(CDC, CDC_SCHEMA)


def metadata(table, origin, config_hash, run_id):
    require(origin in ORIGINS, f"unverified data_origin: {origin!r}")
    if table == LOG:
        source_id, source_table, path = "rees46", "b2.app_events", "incremental"
    else:
        source_id, source_table, path = "b2_shop", ORDERS, "cdc"
    return dict(source_id=source_id, source_table=source_table, capture_path=path,
                data_origin=origin, config_sha256=config_hash, capture_run_id=run_id)


def commit_rows(table, schema, rows, keys, config_hash, fail_at):
    """Single writer holds the local lock across scan, append, readback and slot ACK."""
    stored = table.scan().to_arrow().to_pylist()

    def identity(row):
        return tuple(row[field] for field in keys)

    def semantic(row):
        return {key: value for key, value in row.items() if key != "capture_run_id"}

    require(all(row["config_sha256"] == config_hash for row in stored), "capture config changed")
    existing = {identity(row): row for row in stored}
    require(len(existing) == len(stored), "duplicate committed identity")
    new = []
    for row in rows:
        key = identity(row)
        if key in existing:
            require(semantic(existing[key]) == semantic(row), f"conflicting replay: {key}")
        else:
            new.append(row)
            existing[key] = row
    if fail_at == "before_commit":
        os._exit(22)
    if new:
        table.append(pa.Table.from_pylist(new, schema=schema))
    table.refresh()
    readback = table.scan().to_arrow().to_pylist()
    require(len(readback) == len(existing) and
            {identity(row): row for row in readback} == existing,
            "Iceberg committed row set differs")
    if fail_at == "after_commit":
        os._exit(23)
    snap = table.current_snapshot()
    return dict(seen=len(rows), added=len(new), redelivered=len(rows) - len(new),
                snapshot_id=snap.snapshot_id if snap else None)


def incremental(conn, table, config_hash, run_id, fail_at, reconcile=False):
    times = table.scan(selected_fields=("created_at",)).to_arrow()["created_at"].to_pylist()
    watermark = max(times, default=None)
    lower = watermark - OVERLAP if watermark is not None and not reconcile else None
    query = "SELECT event_id, seq, created_at, payload, data_origin FROM b2.app_events"
    params = ()
    if lower is not None:
        query += " WHERE created_at >= %s"
        params = (lower,)
    source = conn.execute(query + " ORDER BY created_at, event_id", params).fetchall()
    rows = [dict(metadata(LOG, origin, config_hash, run_id), event_id=event_id,
                 seq=seq, created_at=created, payload=payload)
            for event_id, seq, created, payload, origin in source]
    return dict(commit_rows(table, LOG_SCHEMA, rows, ("event_id",), config_hash, fail_at),
                watermark_before=watermark, lower=lower, fetched_seq=[row["seq"] for row in rows])


def read_tuple(body, offset, columns=ORDER_COLUMNS):
    count, = struct.unpack_from("!H", body, offset)
    require(count == len(columns), "unexpected tuple width")
    offset += 2
    row = {}
    for column in columns:
        marker = body[offset:offset + 1]
        offset += 1
        if marker == b"n":
            row[column] = None
            continue
        require(marker == b"t", "unsupported pgoutput field")
        size, = struct.unpack_from("!I", body, offset)
        offset += 4
        require(offset + size <= len(body), "truncated pgoutput field")
        row[column] = body[offset:offset + size].decode()
        offset += size
    return row, offset


def read_change(kind, body, columns=ORDER_COLUMNS, key="order_id"):
    tag = body[4:5]
    before = after = None
    offset = 5
    if kind in (b"U", b"D"):
        require(tag == b"O", "expected full old tuple")
        before, offset = read_tuple(body, offset, columns)
    if kind == b"U":
        tag = body[offset:offset + 1]
        offset += 1
    if kind in (b"I", b"U"):
        require(tag == b"N", "expected new tuple")
        after, offset = read_tuple(body, offset, columns)
    require(offset == len(body), "unexpected trailing tuple bytes")
    if before and after:
        require(before[key] == after[key], "mutable change key")
    return before, after


def read_attribution(body, key="order_id", expected_prefix=b"elp_b2_origin"):
    require(body[:1] == b"\x01", "expected transactional provenance")
    prefix, payload = body[9:].split(b"\0", 1)
    size, = struct.unpack_from("!I", payload)
    require(prefix == expected_prefix and size == len(payload) - 4, "invalid provenance frame")
    evidence = json.loads(payload[4:])
    require(isinstance(evidence, dict) and evidence.keys() == {key, "op", "data_origin"},
            "invalid provenance envelope")
    require(evidence["data_origin"] in ORIGINS, "unknown change origin")
    return evidence


def decode(frames, table_oid, config_hash, run_id, *, columns=ORDER_COLUMNS,
           relation=RELATION, key="order_id", prefix=b"elp_b2_origin", row_metadata=None):
    """Decode a pinned relation and its per-change transactional provenance."""
    if row_metadata is None:
        def row_metadata(origin):
            return metadata(CDC, origin, config_hash, run_id)
    pending = relation_seen = False
    attribution = None
    changes = []
    committed = []
    last_end = None
    operations = {b"I": "INSERT", b"U": "UPDATE", b"D": "DELETE"}
    for position, sql_xid, frame in frames:
        kind, body = frame[:1], frame[1:]
        if kind == b"B":
            require(not pending, "nested pgoutput transaction")
            final, pg_time, xid = struct.unpack("!QqI", body)
            require(xid == sql_xid, "pgoutput begin xid differs")
            pending = True
            changes = []
            continue
        require(pending and xid == sql_xid, "frame outside its transaction")
        if kind == b"R":
            require(body == struct.pack("!I", table_oid) + relation, f"source relation changed: {body.hex()}")
            relation_seen = True
        elif kind == b"M":
            require(attribution is None, "unpaired change provenance")
            attribution = read_attribution(body, key, prefix)
        elif kind in operations:
            require(relation_seen and struct.unpack_from("!I", body)[0] == table_oid,
                    "unknown pgoutput relation")
            before, after = read_change(kind, body, columns, key)
            entity_id = (after or before)[key]
            op = operations[kind]
            require(attribution is not None and
                    (attribution[key], attribution["op"]) == (entity_id, op),
                    "missing or mismatched per-change provenance")
            origin = attribution["data_origin"]
            require(after is None or after["data_origin"] == origin, "row/change origin differs")
            attribution = None
            changes.append(dict(row_metadata(origin),
                                ordinal=len(changes) + 1, xid=xid, op=op,
                                **{key: entity_id},
                                before=canonical(before) if before else None,
                                after=canonical(after) if after else None))
        elif kind == b"C":
            flags, commit, end, commit_time = struct.unpack("!BQQq", body)
            require(not flags and (commit, commit_time) == (final, pg_time) and
                    commit < end == lsn_int(position) and
                    (last_end is None or end > lsn_int(last_end)) and
                    changes and attribution is None, "invalid or incomplete pgoutput commit")
            committed.extend(dict(row, end_lsn=position,
                                  committed_at=PG_EPOCH + timedelta(microseconds=commit_time))
                             for row in changes)
            last_end = position
            pending = False
        else:
            raise ValueError(f"unsupported pgoutput frame: {kind!r}")
    require(not pending, "partial pgoutput transaction")
    return committed, last_end


def peek(conn, slot=SLOT):
    return conn.execute(
        """SELECT lsn::text, xid::text::bigint, data
           FROM pg_logical_slot_peek_binary_changes(
             %s, pg_current_wal_flush_lsn(), 64,
             'proto_version', '1', 'publication_names', %s, 'messages', 'true')
           WITH ORDINALITY AS m(lsn, xid, data, ordinal) ORDER BY ordinal""",
        (slot, slot),
    ).fetchall()


def confirmed(conn, slot=SLOT):
    return conn.execute("SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = %s",
                        (slot,)).fetchone()[0]


def cdc(conn, table, config_hash, run_id, fail_at, *, slot=SLOT, orders=ORDERS,
        columns=ORDER_COLUMNS, relation=RELATION, row_metadata=None):
    before = confirmed(conn, slot)
    oid, = conn.execute("SELECT %s::regclass::oid", (orders,)).fetchone()
    frames = peek(conn, slot)
    rows, last_end = decode(frames, oid, config_hash, run_id, columns=columns,
                            relation=relation, row_metadata=row_metadata)
    summary = commit_rows(table, CDC_SCHEMA, rows, ("end_lsn", "ordinal"), config_hash, fail_at)
    if last_end is not None:
        advanced, = conn.execute("SELECT end_lsn::text FROM pg_replication_slot_advance(%s, %s)",
                                 (slot, last_end)).fetchone()
        require(advanced == last_end and confirmed(conn, slot) == last_end, "slot advance differs")
    return dict(summary, confirmed_before=before, confirmed_after=confirmed(conn, slot),
                wal_bytes_behind=int(conn.execute(
                    "SELECT pg_wal_lsn_diff(pg_current_wal_flush_lsn(), %s)", (confirmed(conn, slot),)
                ).fetchone()[0]),
                frame_kinds=[chr(frame[0]) for _, _, frame in frames])


def bootstrap_orders(conn, table, config_hash, run_id):
    """Fixture-only handoff: the producer is quiescent until the bootstrap commits."""
    start = confirmed(conn)
    require(not peek(conn), "fixture writes occurred before bootstrap")
    rows = []
    for ordinal, fields in enumerate(conn.execute(
        "SELECT order_id, status, paid_at::text, data_origin FROM b2.orders ORDER BY order_id"
    ), 1):
        row = dict(zip(ORDER_COLUMNS, fields, strict=True))
        rows.append(dict(metadata(CDC, row["data_origin"], config_hash, run_id),
                         end_lsn=start, ordinal=ordinal, xid=None, committed_at=None,
                         op="SNAPSHOT", order_id=row["order_id"], before=None, after=canonical(row)))
    return commit_rows(table, CDC_SCHEMA, rows, ("end_lsn", "ordinal"), config_hash, None)


def events_from_bronze(rows, events_from, *, origins=ORIGINS):
    """Materialize an in-memory view from append-only bronze for the B2 readback."""
    current = {}
    for row in sorted(rows, key=lambda row: (lsn_int(row["end_lsn"]), row["ordinal"])):
        if row["data_origin"] not in origins:
            continue
        key = (row["source_id"], row["order_id"])
        if row["op"] == "DELETE":
            current.pop(key, None)
        else:
            current[key] = (json.loads(row["after"]), row["data_origin"])
    events = {}
    for (source, order_id), (values, origin) in current.items():
        for name, column in events_from.items():
            if values[column] is None:
                continue
            event_id = f"{source}:orders:{order_id}:{name}"
            events[event_id] = dict(
                event_ts=datetime.fromisoformat(values[column]).astimezone(UTC).isoformat(),
                data_origin=origin,
            )
    return events


def capture(conn, root, mode, config_hash, run_id, fail_at=None):
    with (root / "capture.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        cat = catalog(root)
        if mode in ("incremental", "reconcile"):
            return incremental(conn, cat.load_table(LOG), config_hash, run_id, fail_at,
                               reconcile=mode == "reconcile")
        if mode == "bootstrap":
            return bootstrap_orders(conn, cat.load_table(CDC), config_hash, run_id)
        require(mode == "cdc", "invalid capture mode")
        return cdc(conn, cat.load_table(CDC), config_hash, run_id, fail_at)
