"""Schedule commit-ordered Retail journal changes after an explicit snapshot pin."""

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
import json
from typing import Protocol
from uuid import UUID

from psycopg.pq import TransactionStatus


KEYS = {"orders": ("order_id",), "order_items": ("order_id", "line_no"),
        "products": ("product_id",)}
COLUMNS = {
    "orders": ("order_id", "customer_id", "created_at", "paid_at", "action", "data_origin"),
    "order_items": ("order_id", "line_no", "event_id", "product_id", "customer_id",
                    "created_at", "event_date", "action", "quantity", "unit_price",
                    "description", "country", "sheet_name", "xlsx_row", "data_origin"),
    "products": ("product_id",),
}


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def normalize_row(table, row):
    """Normalize the snapshot candidate's decoded payload or a decoded journal image."""
    if row is None:
        return None
    if row.keys() != set(COLUMNS[table]):
        raise ValueError(f"unexpected Retail columns in {table}")
    row = dict(row)
    for column in ("created_at", "paid_at"):
        if row.get(column) is not None:
            value = row[column]
            if isinstance(value, str):
                value = datetime.fromisoformat(value)
            if value.utcoffset() is None:
                raise ValueError(f"Retail {column} needs an explicit offset")
            row[column] = value.astimezone(timezone.utc).isoformat()
    if table == "order_items":
        row["event_date"] = str(row["event_date"])
        for column in ("quantity", "unit_price"):
            row[column] = str(Decimal(row[column]))
    return row


def row_key(table, row):
    return canonical([row[column] for column in KEYS[table]])


def decode_image(table, raw):
    return canonical(normalize_row(table, json.loads(raw, parse_float=Decimal))) if raw else None


@dataclass(frozen=True)
class SourceMark:
    stream_id: UUID
    database: str
    cursor: int


@dataclass(frozen=True)
class SnapshotBoundary:
    """A verified Bronze baseline and the journal mark read in its source snapshot."""

    mark: SourceMark
    snapshot_lsn: str
    bronze_table_uuid: UUID
    bronze_snapshot_id: int
    config_sha256: str
    snapshot_sha256: str


@dataclass(frozen=True)
class Checkpoint:
    boundary: SnapshotBoundary
    cursor: int

    @classmethod
    def start(cls, boundary):
        return cls(boundary, boundary.mark.cursor)


@dataclass(frozen=True)
class Change:
    cursor: int
    transaction: str
    table: str
    operation: str
    before: str | None
    after: str | None


@dataclass(frozen=True)
class Batch:
    checkpoint: Checkpoint
    changes: tuple[Change, ...]

    @property
    def next_checkpoint(self):
        return Checkpoint(self.checkpoint.boundary, self.changes[-1].cursor)

    @property
    def digest(self):
        digest = sha256()
        for change in self.changes:
            envelope = [change.cursor, change.transaction, change.table, change.operation,
                        change.before, change.after]
            digest.update((canonical(envelope) + "\n").encode())
        return digest.hexdigest()


class Sink(Protocol):
    def checkpoint(self) -> Checkpoint:
        """Return the trusted durable checkpoint bound to the baseline."""
        ...

    def publish(self, batch: Batch) -> Checkpoint:
        """Publish a complete batch against the expected checkpoint.

        Serialize writers or use CAS. Expose the new checkpoint after durable readback.
        Recover ambiguous publishes by matching the same cursor interval and digest.
        """
        ...


def snapshot_mark(conn):
    """Read the mark inside the same imported source snapshot as the initial rows."""
    if conn.info.transaction_status != TransactionStatus.INTRANS:
        raise ValueError("Retail mark requires an open source snapshot")
    mode = conn.execute("SELECT current_setting('transaction_isolation'), "
                        "current_setting('transaction_read_only')").fetchone()
    if mode != ("repeatable read", "on"):
        raise ValueError("Retail mark requires read-only repeatable read")
    stream_id, database, high = conn.execute(
        "SELECT stream_id, current_database(), high FROM retail_incremental.position WHERE singleton"
    ).fetchone()
    return SourceMark(stream_id, database, high)


def schedule(conn, checkpoint, *, row_limit=10000):
    """Take the next prefix of committed changes, extending the limit through the last transaction."""
    if type(row_limit) is not int or row_limit < 1:
        raise ValueError("Retail row limit must be positive")
    if conn.info.transaction_status != TransactionStatus.IDLE:
        raise ValueError("Retail scheduling requires an idle connection")
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        high = snapshot_mark(conn)
        mark = checkpoint.boundary.mark
        if (high.stream_id, high.database) != (mark.stream_id, mark.database):
            raise ValueError("Retail source stream changed")
        if not mark.cursor <= checkpoint.cursor <= high.cursor:
            raise ValueError("Retail checkpoint outside visible journal")
        if checkpoint.cursor == high.cursor:
            return None

        # An earlier transaction cannot own a later cursor because the writer lock lasts to commit.
        # Extend a page to the last row of its final source transaction.
        end, = conn.execute("""
            SELECT max(cursor_id) FROM retail_incremental.journal WHERE transaction_id = (
                SELECT transaction_id FROM (
                    SELECT cursor_id, transaction_id FROM retail_incremental.journal
                    WHERE cursor_id > %s AND cursor_id <= %s ORDER BY cursor_id LIMIT %s
                ) AS page ORDER BY cursor_id DESC LIMIT 1
            )
        """, (checkpoint.cursor, high.cursor, row_limit)).fetchone()
        if end is None or end > high.cursor:
            raise ValueError("Retail journal frontier is incomplete")
        records = conn.execute("""
            SELECT cursor_id, transaction_id::text, source_table, operation,
                   before_row::text, after_row::text
            FROM retail_incremental.journal WHERE cursor_id > %s AND cursor_id <= %s
            ORDER BY cursor_id
        """, (checkpoint.cursor, end)).fetchall()
        if (len(records) != end - checkpoint.cursor
                or (len(records) < row_limit and end != high.cursor)):
            raise ValueError("Retail journal has a gap")
        if checkpoint.cursor > mark.cursor:
            previous = conn.execute("""
                SELECT transaction_id::text FROM retail_incremental.journal WHERE cursor_id = %s
            """, (checkpoint.cursor,)).fetchone()
            if previous is None or previous[0] == records[0][1]:
                raise ValueError("Retail checkpoint is not a transaction boundary")
        changes = tuple(Change(cursor, tx, table, op, decode_image(table, before),
                               decode_image(table, after))
                        for cursor, tx, table, op, before, after in records)
        return Batch(checkpoint, changes)


def run_once(conn, sink: Sink, *, row_limit=10000):
    """Schedule and publish one batch. A concurrent checkpoint change requires a fresh run."""
    checkpoint = sink.checkpoint()
    batch = schedule(conn, checkpoint, row_limit=row_limit)
    if batch is None:
        return checkpoint
    confirmed = sink.publish(batch)
    if confirmed != batch.next_checkpoint:
        raise ValueError("Retail sink returned an unexpected checkpoint")
    return confirmed
