"""Read narrow projections of one attested first-load Silver table."""

import hashlib
import json
import os
import re
import sqlite3
import stat
from collections.abc import Generator, Iterator
from contextlib import closing
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

from generalization.source_v2.stage2_daily_aggregate import _OFFSET_TIMESTAMP

from .source_first_load import _MAX_BYTES, _MAX_RELATIONS, _MAX_ROW_BYTES, _MAX_ROWS
from .stage2_source import FirstLoadArtifacts


# Allow for SQLite page and schema overhead beyond the loader's JSON budget.
_MAX_DATABASE_BYTES = 4 * _MAX_BYTES
_MAX_GROUPED_COLUMNS = 256
_MAX_FILTER_CHOICES = 100
_MAX_FILTER_VALUE_LENGTH = 256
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


def _payload_fields(payload: str) -> dict[str, object]:
    try:
        pairs = json.loads(payload, parse_float=Decimal, parse_int=_exact_integer,
                           parse_constant=_invalid_constant, object_pairs_hook=_JSONObject)
    except (ValueError, InvalidOperation, RecursionError):
        pass
    else:
        if isinstance(pairs, _JSONObject):
            fields = dict(pairs)
            if len(fields) == len(pairs):
                return fields
    raise Stage2SilverError("silver_payload_invalid")


def _filter_value(fields: dict[str, object], filter_column: str) -> str | None:
    value = fields.get(filter_column)
    if type(value) is str or (value is None and filter_column in fields):
        return value
    raise Stage2SilverError("silver_payload_invalid")


def _parse_offset_timestamp(value: object) -> datetime:
    if type(value) is str and _OFFSET_TIMESTAMP.fullmatch(value):
        timestamp = datetime.fromisoformat(value)
        if timestamp.utcoffset() is not None:
            return timestamp
    raise ValueError("invalid_offset_timestamp")


def _day_value(fields: dict[str, object], day_column: str, date_is_timestamptz: bool) -> str:
    day = fields.get(day_column)
    if type(day) is str:
        try:
            if date_is_timestamptz:
                _parse_offset_timestamp(day)
                return day
            if len(day) == 10 and date.fromisoformat(day).isoformat() == day:
                return day
        except ValueError:
            pass
    raise Stage2SilverError("silver_payload_invalid")


def _project(
    fields: dict[str, object], day_column: str, amount_column: str, filter_column: str | None,
    date_is_timestamptz: bool,
) -> dict[str, str | int | Decimal | None]:
    amount = fields.get(amount_column)
    if not (type(amount) is int or type(amount) is Decimal and amount.is_finite()):
        raise Stage2SilverError("silver_payload_invalid")
    row: dict[str, str | int | Decimal | None] = {
        day_column: _day_value(fields, day_column, date_is_timestamptz), amount_column: amount,
    }
    if filter_column is not None:
        row[filter_column] = _filter_value(fields, filter_column)
    return row


def _distinct_value(fields: dict[str, object], column: str) -> str | int | Decimal | None:
    value = fields.get(column)
    if (type(value) is str or type(value) is int or type(value) is Decimal and value.is_finite()
            or value is None and column in fields):
        return value
    raise Stage2SilverError("silver_payload_invalid")


def _read_payloads(
    data: bytes, table: str, count: int,
) -> Iterator[str]:
    ordinal = 0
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
            yield payload
    if ordinal != count:
        raise Stage2SilverError("silver_count_mismatch")


def _valid_columns(columns: tuple[str, ...]) -> bool:
    return (all(type(name) is str and name and "\x00" not in name for name in columns)
            and len(set(columns)) == len(columns))


def _verified_payloads(
    artifacts: FirstLoadArtifacts,
    *,
    expected_sha256: str,
    expected_source_count: int,
    expected_bronze_count: int,
    expected_silver_count: int,
    columns: tuple[str, ...],
) -> Generator[str]:
    if (not isinstance(artifacts, FirstLoadArtifacts) or type(expected_sha256) is not str
            or not _SHA256.fullmatch(expected_sha256)):
        raise Stage2SilverError("silver_receipt_invalid")
    counts = (expected_source_count, expected_bronze_count, expected_silver_count)
    if (any(type(count) is not int or not 0 <= count <= _MAX_ROWS for count in counts)
            or len(set(counts)) != 1):
        raise Stage2SilverError("silver_expected_counts_invalid")
    if not _valid_columns(columns):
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
        yield from _read_payloads(data, table, expected_silver_count)
    except (sqlite3.Error, UnicodeError):
        pass
    else:
        return
    raise Stage2SilverError("silver_sqlite_read_failed")


def read_stage2_observed_timestamp(
    artifacts: FirstLoadArtifacts,
    *,
    expected_sha256: str,
    expected_source_count: int,
    expected_bronze_count: int,
    expected_silver_count: int,
    column: str,
) -> str | None:
    """Preview the latest verified TIMESTAMPTZ as scalar metadata in UTC.

    The trusted caller supplies the approved TIMESTAMPTZ column and first-load
    receipt. Empty tables and columns containing only nulls yield None.
    """
    latest: datetime | None = None
    with closing(_verified_payloads(
        artifacts,
        expected_sha256=expected_sha256,
        expected_source_count=expected_source_count,
        expected_bronze_count=expected_bronze_count,
        expected_silver_count=expected_silver_count,
        columns=(column,),
    )) as payloads:
        for payload in payloads:
            fields = _payload_fields(payload)
            value = fields.get(column)
            if value is None and column in fields:
                continue
            try:
                timestamp = _parse_offset_timestamp(value).astimezone(UTC)
            except (ValueError, OverflowError):
                raise Stage2SilverError("silver_payload_invalid") from None
            if latest is None or timestamp > latest:
                latest = timestamp
    return latest.isoformat() if latest is not None else None


def read_stage2_silver(
    artifacts: FirstLoadArtifacts,
    *,
    expected_sha256: str,
    expected_source_count: int,
    expected_bronze_count: int,
    expected_silver_count: int,
    day_column: str,
    amount_column: str,
    filter_column: str | None = None,
    date_is_timestamptz: bool = False,
) -> tuple[dict[str, str | int | Decimal | None], ...]:
    """Read the approved temporal, exact numeric and optional nullable text fields.

    Call from the approved publisher with the digest and counts captured at
    first-load receipt and column names validated against the approved draft.
    The temporal field is a DATE by default. For TIMESTAMPTZ, require an
    offset-aware timestamp and return the original string for later bucketing.
    Return rows in first-load order after all checks pass.
    """
    if type(date_is_timestamptz) is not bool:
        raise Stage2SilverError("silver_projection_invalid")
    columns: tuple[str, ...] = (day_column, amount_column)
    if filter_column is not None:
        columns += (filter_column,)
    with closing(_verified_payloads(
        artifacts,
        expected_sha256=expected_sha256,
        expected_source_count=expected_source_count,
        expected_bronze_count=expected_bronze_count,
        expected_silver_count=expected_silver_count,
        columns=columns,
    )) as payloads:
        return tuple(
            _project(_payload_fields(payload), day_column, amount_column, filter_column, date_is_timestamptz)
            for payload in payloads
        )


def read_stage2_silver_counts(
    artifacts: FirstLoadArtifacts,
    *,
    expected_sha256: str,
    expected_source_count: int,
    expected_bronze_count: int,
    expected_silver_count: int,
    day_column: str,
    distinct_columns: tuple[str, ...],
    filter_column: str | None = None,
    date_is_timestamptz: bool = False,
) -> tuple[dict[str, str | int | Decimal | None], ...]:
    """Read the day, optional filter and approved distinct fields in first-load order.

    Pass an empty distinct tuple for count(*). A distinct field shared with the
    day or filter retains that field's validation. Distinct nulls are preserved.
    """
    if (type(date_is_timestamptz) is not bool or type(distinct_columns) is not tuple
            or not _valid_columns(distinct_columns)):
        raise Stage2SilverError("silver_projection_invalid")
    columns = (day_column,) if filter_column is None else (day_column, filter_column)
    extra_columns = tuple(column for column in distinct_columns if column not in columns)
    rows: list[dict[str, str | int | Decimal | None]] = []
    with closing(_verified_payloads(
        artifacts,
        expected_sha256=expected_sha256,
        expected_source_count=expected_source_count,
        expected_bronze_count=expected_bronze_count,
        expected_silver_count=expected_silver_count,
        columns=columns + extra_columns,
    )) as payloads:
        for payload in payloads:
            fields = _payload_fields(payload)
            row: dict[str, str | int | Decimal | None] = {
                day_column: _day_value(fields, day_column, date_is_timestamptz),
            }
            if filter_column is not None:
                row[filter_column] = _filter_value(fields, filter_column)
            for column in extra_columns:
                row[column] = _distinct_value(fields, column)
            rows.append(row)
    return tuple(rows)


def read_stage2_silver_grouped(
    artifacts: FirstLoadArtifacts,
    *,
    expected_sha256: str,
    expected_source_count: int,
    expected_bronze_count: int,
    expected_silver_count: int,
    columns: tuple[str, ...],
) -> tuple[dict[str, str | int | Decimal | None], ...]:
    """Read exact scalar fields for the trusted grouped publication caller.

    Pass only the selected scalar columns from the registered publication plan.
    The caller must authorize the projection against that plan before reading
    and must never forward tool or model input as column names. Rows retain
    first-load order and explicit nulls.
    """
    if type(columns) is not tuple or not 1 <= len(columns) <= _MAX_GROUPED_COLUMNS:
        raise Stage2SilverError("silver_projection_invalid")
    rows: list[dict[str, str | int | Decimal | None]] = []
    with closing(_verified_payloads(
        artifacts,
        expected_sha256=expected_sha256,
        expected_source_count=expected_source_count,
        expected_bronze_count=expected_bronze_count,
        expected_silver_count=expected_silver_count,
        columns=columns,
    )) as payloads:
        for payload in payloads:
            fields = _payload_fields(payload)
            rows.append({column: _distinct_value(fields, column) for column in columns})
    return tuple(rows)


def read_stage2_filter_choices(
    artifacts: FirstLoadArtifacts,
    *,
    expected_sha256: str,
    expected_source_count: int,
    expected_bronze_count: int,
    expected_silver_count: int,
    filter_column: str,
) -> tuple[str, ...]:
    """Read exact, sorted text choices from one vetted column for a trusted human.

    The caller authorizes the human and vets the column before calling. Keep
    choices out of model inputs, general row disclosure and preapproval
    aggregates. Nulls contribute no choice. Invalid values and limit
    violations fail the whole read.
    """
    choices: set[str] = set()
    with closing(_verified_payloads(
        artifacts,
        expected_sha256=expected_sha256,
        expected_source_count=expected_source_count,
        expected_bronze_count=expected_bronze_count,
        expected_silver_count=expected_silver_count,
        columns=(filter_column,),
    )) as payloads:
        for payload in payloads:
            value = _filter_value(_payload_fields(payload), filter_column)
            if value is None:
                continue
            if not 0 < len(value) <= _MAX_FILTER_VALUE_LENGTH or not value.isprintable():
                raise Stage2SilverError("silver_filter_value_invalid")
            choices.add(value)
            if len(choices) > _MAX_FILTER_CHOICES:
                raise Stage2SilverError("silver_filter_choices_limit")
    return tuple(sorted(choices))
