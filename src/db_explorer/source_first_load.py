"""Load one admitted PostgreSQL snapshot into local Iceberg Bronze and SQLite Silver."""

import sqlite3
from collections.abc import Callable, Sequence
from contextlib import closing
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.pq import TransactionStatus
from psycopg.rows import tuple_row

from db_explorer.source_probe import PostgresSource


_MAX_RELATIONS = 100
_MAX_ROWS = 10_000
_MAX_ROW_BYTES = 1024 * 1024
_MAX_BYTES = 16 * 1024 * 1024
_LOCAL_TABLE = """
    WITH RECURSIVE members AS (
        SELECT rel.oid, rel.relkind
        FROM pg_class AS rel JOIN pg_namespace AS ns ON ns.oid = rel.relnamespace
        WHERE ns.nspname::text = %s AND rel.relname::text = %s
        UNION
        SELECT child.oid, child.relkind
        FROM members
        JOIN pg_inherits AS inh ON inh.inhparent = members.oid
        JOIN pg_class AS child ON child.oid = inh.inhrelid
    )
    SELECT coalesce(bool_and(relkind IN ('r', 'p')), false) FROM members
"""


class CollectionMode(StrEnum):
    SNAPSHOT = "snapshot"
    INCREMENTAL = "incremental"
    CDC = "cdc"


class FirstLoadError(RuntimeError):
    """A stable failure code suitable for job status or logging."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class SelectedRelation:
    inspected: PostgresSource
    key: tuple[str, ...]
    mode: CollectionMode


@dataclass(frozen=True)
class LoadProgress:
    phase: str
    completed_relations: int
    total_relations: int


@dataclass(frozen=True)
class RelationLoad:
    schema: str
    table: str
    key: tuple[str, ...]
    configured_mode: CollectionMode
    target_table: str
    source_count: int
    bronze_count: int
    silver_count: int


@dataclass(frozen=True)
class FirstLoadResult:
    directory: Path
    relations: tuple[RelationLoad, ...]
    baseline_mode: CollectionMode = CollectionMode.SNAPSHOT
    status: str = "loaded"


@dataclass
class _SourceRows:
    count: int
    rows: list[tuple[int, str | None, str]]
    byte_count: int


def _validate_selection(selections: tuple[SelectedRelation, ...], max_rows: int) -> None:
    if not 1 <= len(selections) <= _MAX_RELATIONS or not 1 <= max_rows <= _MAX_ROWS:
        raise FirstLoadError("invalid_limits_or_selection")

    seen = set()
    for selection in selections:
        source = selection.inspected
        names = (source.schema, source.table, *(column.name for column in source.columns))
        columns = set(names[2:])
        if (
            not columns
            or len(columns) != len(source.columns)
            or any(not name or "\x00" in name for name in names)
            or names[:2] in seen
            or len(set(selection.key)) != len(selection.key)
            or not set(selection.key) <= columns
            or selection.mode not in tuple(CollectionMode)
            or (not selection.key and selection.mode != CollectionMode.SNAPSHOT)
        ):
            raise FirstLoadError("invalid_selection")
        seen.add(names[:2])


def _read_relation(connection, cursor, selection, remaining_rows, remaining_bytes) -> _SourceRows:
    source = selection.inspected
    relation = sql.Identifier(source.schema, source.table)
    columns = sql.SQL(", ").join(sql.Identifier(column.name) for column in source.columns)
    limit = remaining_rows + 1
    (count,) = cursor.execute(
        sql.SQL("SELECT count(*) FROM (SELECT 1 FROM {} LIMIT %s) AS bounded").format(relation),
        (limit,),
    ).fetchone()
    if count > remaining_rows:
        raise FirstLoadError("row_limit_exceeded")

    key_json = sql.SQL("NULL::text")
    if selection.key:
        keys = [sql.Identifier("picked", name) for name in selection.key]
        (invalid_key,) = cursor.execute(sql.SQL("""
            SELECT EXISTS (
                SELECT 1 FROM {} AS picked GROUP BY {}
                HAVING count(*) > 1 OR {}
            )
        """).format(
            relation, sql.SQL(", ").join(keys),
            sql.SQL(" OR ").join(sql.SQL("{} IS NOT DISTINCT FROM NULL").format(key) for key in keys),
        )).fetchone()
        if invalid_key:
            raise FirstLoadError("invalid_source_key")
        key_json = sql.SQL(
            "(SELECT row_to_json(key_fields.*)::text FROM (SELECT {}) AS key_fields)"
        ).format(sql.SQL(", ").join(keys))

    query = sql.SQL("""
        SELECT CASE WHEN octet_length(payload) <= %s THEN payload END,
               CASE WHEN octet_length(source_key) <= %s THEN source_key END
        FROM (
            SELECT row_to_json(picked.*)::text AS payload, {} AS source_key
            FROM (SELECT {} FROM {} LIMIT %s) AS picked
        ) AS serialized
    """).format(key_json, columns, relation)

    rows = []
    byte_count = 0
    with connection.cursor(name="db_explorer_first_load", row_factory=tuple_row) as stream:
        stream.itersize = 8
        stream.execute(query, (_MAX_ROW_BYTES, _MAX_ROW_BYTES, limit))
        for ordinal, (payload, key) in enumerate(stream, 1):
            if payload is None or (selection.key and key is None):
                raise FirstLoadError("byte_limit_exceeded")
            byte_count += len(payload.encode("utf-8")) + len((key or "").encode("utf-8"))
            if byte_count > remaining_bytes:
                raise FirstLoadError("byte_limit_exceeded")
            rows.append((ordinal, key, payload))
    if len(rows) != count:
        raise FirstLoadError("source_count_mismatch")
    return _SourceRows(count, rows, byte_count)


def _snapshot(connection, selections, max_rows, report):
    snapshots = []
    remaining_rows, remaining_bytes = max_rows, _MAX_BYTES
    with connection.transaction(), connection.cursor(row_factory=tuple_row) as cursor:
        cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        cursor.execute("SET LOCAL search_path = pg_catalog, pg_temp")
        cursor.execute("SET LOCAL row_security = off")
        cursor.execute("SET LOCAL statement_timeout = '10s'")
        cursor.execute("SET LOCAL lock_timeout = '2s'")
        cursor.execute("SET LOCAL TIME ZONE 'UTC'")
        cursor.execute("SET LOCAL bytea_output = 'hex'")

        # Hold every selected relation before the first read, including against TRUNCATE.
        targets = sorted((item.inspected.schema, item.inspected.table) for item in selections)
        for target in targets:
            relation = sql.Identifier(*target)
            cursor.execute(sql.SQL("LOCK TABLE {} IN ACCESS SHARE MODE").format(relation))

        # Foreign descendants cannot share this PostgreSQL snapshot.
        for target in targets:
            (local_table,) = cursor.execute(_LOCAL_TABLE, target).fetchone()
            if not local_table:
                raise FirstLoadError("source_relation_changed_or_nonlocal")

        for index, selection in enumerate(selections, 1):
            snapshot = _read_relation(connection, cursor, selection, remaining_rows, remaining_bytes)
            snapshots.append(snapshot)
            remaining_rows -= snapshot.count
            remaining_bytes -= snapshot.byte_count
            report("source_read", index)
    return snapshots


def _write_bronze(directory, snapshots, report):
    try:
        import pyarrow as pa
        from pyiceberg.catalog.sql import SqlCatalog
        from sqlalchemy.engine import URL
    except ImportError:
        raise FirstLoadError("iceberg_unavailable") from None

    schema = pa.schema([
        pa.field("row_number", pa.int64(), nullable=False),
        pa.field("source_key", pa.string()),
        pa.field("payload", pa.string(), nullable=False),
    ])
    with SqlCatalog(
        "source_first_load",
        uri=URL.create("sqlite", database=str(directory / "catalog.sqlite")),
        warehouse=str(directory / "warehouse"),
        **{"py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO"},
    ) as catalog:
        catalog.create_namespace("bronze")
        verified = []
        for index, snapshot in enumerate(snapshots, 1):
            identifier = ("bronze", f"relation_{index}")
            table = catalog.create_table(identifier, schema)
            if snapshot.rows:
                table.append(pa.Table.from_pylist(
                    [dict(zip(schema.names, row, strict=True)) for row in snapshot.rows],
                    schema=schema,
                ))
            readback = catalog.load_table(identifier).scan().to_arrow()
            rows = sorted(
                zip(*(readback[name].to_pylist() for name in schema.names), strict=True)
            )
            if readback.num_rows != snapshot.count:
                raise FirstLoadError("bronze_count_mismatch")
            if rows != snapshot.rows:
                raise FirstLoadError("bronze_rows_mismatch")
            verified.append(rows)
            report("bronze_verified", index)
    return verified


def _write_silver(directory, bronze_rows, report):
    database = directory / "silver.sqlite"
    with closing(sqlite3.connect(database)) as connection, connection:
        connection.execute("BEGIN")
        for index, rows in enumerate(bronze_rows, 1):
            table = f"relation_{index}"
            connection.execute(
                f"CREATE TABLE {table} (row_number INTEGER PRIMARY KEY, "
                "source_key TEXT, payload TEXT NOT NULL)"
            )
            connection.executemany(f"INSERT INTO {table} VALUES (?, ?, ?)", rows)

    counts = []
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as connection:
        for index, bronze in enumerate(bronze_rows, 1):
            table = f"relation_{index}"
            (count,) = connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
            if count != len(bronze):
                raise FirstLoadError("silver_count_mismatch")
            rows = connection.execute(
                f"SELECT row_number, source_key, payload FROM {table} ORDER BY row_number"
            ).fetchall()
            if rows != bronze:
                raise FirstLoadError("silver_rows_mismatch")
            counts.append(count)
            report("silver_verified", index)
    return counts


def run_first_load(
    connection: psycopg.Connection,
    selections: Sequence[SelectedRelation],
    directory: str | Path,
    *,
    max_rows: int = _MAX_ROWS,
    progress: Callable[[LoadProgress], None] | None = None,
) -> FirstLoadResult:
    """Use an exclusively borrowed, idle connection already admitted for collection.

    Read every selected relation in one snapshot. Limits apply across the run.
    Keys are checked in PostgreSQL for NULLs and duplicates. Targets carry the
    inspected row projection as PostgreSQL JSON and the selected key as JSON.
    The caller supplies a fresh attempt directory under an existing local parent
    and records success only from the return value. A retry uses a fresh directory.
    Incremental and CDC selections receive only the snapshot baseline.
    Progress reports completed checks and callback errors fail the attempt.
    """
    phase = "invalid_selection"
    try:
        selections = tuple(selections)
        if type(max_rows) is not int:
            raise FirstLoadError("invalid_limits_or_selection")
        _validate_selection(selections, max_rows)

        def report(phase, completed):
            if progress is not None:
                try:
                    progress(LoadProgress(phase, completed, len(selections)))
                    return
                except Exception:
                    pass
                raise FirstLoadError("progress_failed")

        phase = "source_read_failed"
        if connection.info.transaction_status != TransactionStatus.IDLE:
            raise FirstLoadError("connection_not_idle")
        snapshots = _snapshot(connection, selections, max_rows, report)

        phase = "target_directory_failed"
        directory = Path(directory).absolute()
        directory.mkdir(mode=0o700, exist_ok=False)

        phase = "bronze_failed"
        bronze_rows = _write_bronze(directory, snapshots, report)
        phase = "silver_failed"
        silver_counts = _write_silver(directory, bronze_rows, report)
        return FirstLoadResult(directory, tuple(
            RelationLoad(
                selection.inspected.schema, selection.inspected.table, selection.key,
                CollectionMode(selection.mode), f"relation_{index}", source.count,
                len(bronze), silver_count,
            )
            for index, (selection, source, bronze, silver_count) in enumerate(
                zip(selections, snapshots, bronze_rows, silver_counts, strict=True), 1
            )
        ))
    except FirstLoadError:
        raise
    except Exception:
        pass
    raise FirstLoadError(phase)
