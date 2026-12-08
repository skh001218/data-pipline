"""Read the approved projection of one attested first-load Silver table."""

import hashlib
import json
import os
import re
import sqlite3
import stat
from contextlib import closing
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path

from .source_first_load import _MAX_BYTES, _MAX_RELATIONS, _MAX_ROW_BYTES, _MAX_ROWS
from .stage2_source import FirstLoadArtifacts


# Allow for SQLite page and schema overhead beyond the loader's JSON budget.
_MAX_DATABASE_BYTES = 4 * _MAX_BYTES
_TABLE = re.compile(r"relation_([1-9][0-9]{0,2})")
_SHA256 = re.compile(r"[a-f0-9]{64}")
_COLUMNS = (
    ("row_number", "INTEGER", 0, None, 1, 0),
    ("source_key", "TEXT", 0, None, 0, 0),
    ("payload", "TEXT", 1, None, 0, 0),
)


class Stage2SilverError(ValueError):
    """A stable failure code with no Silver row content."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def _open_directory(path: Path) -> int:
    # Pin each component before opening the next one, without following links.
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    directory = os.open(path.anchor, flags)
    try:
        for part in path.parts[1:]:
            child = os.open(part, flags, dir_fd=directory)
            os.close(directory)
            directory = child
        return directory
    except BaseException:
        os.close(directory)
        raise


def _reject_wal(directory: int, filename: str) -> None:
    try:
        os.stat(filename + "-wal", dir_fd=directory, follow_symlinks=False)
    except FileNotFoundError:
        return
    raise Stage2SilverError("silver_wal_present")


def _read_bytes(path: Path) -> bytes:
    try:
        directory = _open_directory(path.parent)
        try:
            _reject_wal(directory, path.name)
            flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
            fd = os.open(path.name, flags, dir_fd=directory)
            try:
                before = os.fstat(fd)
                if not stat.S_ISREG(before.st_mode):
                    raise Stage2SilverError("silver_file_invalid")
                if not 100 <= before.st_size <= _MAX_DATABASE_BYTES:
                    raise Stage2SilverError("silver_size_invalid")
                with os.fdopen(fd, "rb", closefd=False) as handle:
                    data = handle.read(before.st_size + 1)
                after = os.fstat(fd)
                if (len(data) != before.st_size or before.st_size != after.st_size
                        or before.st_mtime_ns != after.st_mtime_ns or before.st_ctime_ns != after.st_ctime_ns):
                    raise Stage2SilverError("silver_file_changed")
            finally:
                os.close(fd)
            _reject_wal(directory, path.name)
            return data
        finally:
            os.close(directory)
    except OSError:
        pass
    raise Stage2SilverError("silver_file_unavailable")


class _JSONObject(list):
    """Keep object members distinguishable from arrays and preserve duplicate keys."""


def _exact_integer(token: str) -> int | Decimal:
    # PostgreSQL bigint fits in 19 digits. Wider JSON integers can be numeric.
    return int(token) if len(token.removeprefix("-")) <= 19 else Decimal(token)


def _invalid_constant(_token: str) -> None:
    raise ValueError


def _project(payload: str, day_column: str, amount_column: str) -> dict[str, str | int | Decimal]:
    try:
        pairs = json.loads(payload, parse_float=Decimal, parse_int=_exact_integer,
                           parse_constant=_invalid_constant, object_pairs_hook=_JSONObject)
    except (ValueError, InvalidOperation, RecursionError):
        pass
    else:
        if isinstance(pairs, _JSONObject):
            fields = dict(pairs)
            if len(fields) == len(pairs):
                day, amount = fields.get(day_column), fields.get(amount_column)
                if (type(day) is str and len(day) == 10
                        and (type(amount) is int or type(amount) is Decimal and amount.is_finite())):
                    try:
                        if date.fromisoformat(day).isoformat() == day:
                            return {day_column: day, amount_column: amount}
                    except ValueError:
                        pass
    raise Stage2SilverError("silver_payload_invalid")


def _read_rows(
    data: bytes, table: str, count: int, day_column: str, amount_column: str,
) -> tuple[dict[str, str | int | Decimal], ...]:
    rows = []
    with closing(sqlite3.connect(":memory:")) as connection:
        connection.deserialize(data)
        connection.execute("PRAGMA trusted_schema = OFF")
        connection.execute("PRAGMA query_only = ON")
        objects = connection.execute(f'PRAGMA main.table_list("{table}")').fetchall()
        if objects != [("main", table, "table", 3, 0, 0)]:
            raise Stage2SilverError("silver_table_mismatch")
        columns = connection.execute(f'PRAGMA main.table_xinfo("{table}")').fetchall()
        if tuple(column[1:] for column in columns) != _COLUMNS:
            raise Stage2SilverError("silver_table_mismatch")
        cursor = connection.execute(
            f'SELECT row_number, CASE WHEN length(CAST(payload AS BLOB)) <= ? THEN payload END '
            f'FROM main."{table}" ORDER BY row_number LIMIT ?',
            (_MAX_ROW_BYTES, count + 1),
        )
        for ordinal, (row_number, payload) in enumerate(cursor, start=1):
            if ordinal > count:
                raise Stage2SilverError("silver_count_mismatch")
            if type(row_number) is not int or row_number != ordinal:
                raise Stage2SilverError("silver_row_number_mismatch")
            if type(payload) is not str:
                raise Stage2SilverError("silver_payload_invalid")
            rows.append(_project(payload, day_column, amount_column))
    if len(rows) != count:
        raise Stage2SilverError("silver_count_mismatch")
    return tuple(rows)


def read_stage2_silver(
    artifacts: FirstLoadArtifacts,
    *,
    expected_sha256: str,
    expected_source_count: int,
    expected_bronze_count: int,
    expected_silver_count: int,
    day_column: str,
    amount_column: str,
) -> tuple[dict[str, str | int | Decimal], ...]:
    """Read the selected DATE and exact numeric fields in first-load row order.

    Call from the approved publisher with the digest captured at first-load
    receipt, counts for this relation from that receipt, and column names
    validated against the approved draft. Return rows only after all checks pass.
    """
    if (not isinstance(artifacts, FirstLoadArtifacts) or type(expected_sha256) is not str
            or not _SHA256.fullmatch(expected_sha256)):
        raise Stage2SilverError("silver_receipt_invalid")
    counts = (expected_source_count, expected_bronze_count, expected_silver_count)
    if (any(type(count) is not int or not 0 <= count <= _MAX_ROWS for count in counts)
            or len(set(counts)) != 1):
        raise Stage2SilverError("silver_expected_counts_invalid")
    if (any(type(name) is not str or not name or "\x00" in name for name in (day_column, amount_column))
            or day_column == amount_column):
        raise Stage2SilverError("silver_projection_invalid")
    table = artifacts.silver_table
    match = _TABLE.fullmatch(table) if type(table) is str else None
    if (not match or int(match[1]) > _MAX_RELATIONS
            or artifacts.bronze_identifier != ("bronze", table)):
        raise Stage2SilverError("silver_table_mismatch")
    path = artifacts.silver_database
    if (not isinstance(path, Path) or path.anchor != "/" or ".." in path.parts
            or path.name != "silver.sqlite"
            or artifacts.bronze_catalog != path.with_name("catalog.sqlite")
            or artifacts.bronze_warehouse != path.with_name("warehouse")):
        raise Stage2SilverError("silver_provenance_mismatch")

    data = _read_bytes(path)
    if hashlib.sha256(data).hexdigest() != expected_sha256:
        raise Stage2SilverError("silver_sha256_mismatch")
    if data[:16] != b"SQLite format 3\x00" or data[18:20] != b"\x01\x01":
        raise Stage2SilverError("silver_sqlite_format_invalid")
    try:
        return _read_rows(data, table, expected_silver_count, day_column, amount_column)
    except (sqlite3.Error, UnicodeError):
        pass
    raise Stage2SilverError("silver_sqlite_read_failed")
