"""Build offline daily aggregates from caller-verified Silver rows."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import MAX_EMAX, MIN_EMIN, ROUND_HALF_EVEN, Context, Decimal, Inexact, InvalidOperation, Overflow
import re
from typing import Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .mart_candidate_gate import FailedMartCandidate, gate_candidate_grain


type Relation = tuple[str, str]  # PostgreSQL schema and table, as literal names.
type RegisteredColumns = Mapping[Relation, Mapping[str, str]]
type DailySumRow = tuple[str, int | Decimal]

_INTEGER_TYPES = frozenset({"smallint", "integer", "bigint"})
_NUMERIC_TYPE = re.compile(r"numeric(?:\([1-9][0-9]*,-?[0-9]+\))?")
_TIMESTAMPTZ_TYPE = re.compile(r"timestamp(?:\([0-6]\))? with time zone")
_TEXT_TYPE = re.compile(r"text|(?:character varying|varchar)(?:\([1-9][0-9]*\))?")
_MEASURE_NAME = re.compile(r"[a-z][a-z0-9_]{0,62}", re.ASCII)
_OFFSET_TIMESTAMP = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?"
    r"(?:Z|[+-](?:[01][0-9]|2[0-3])(?::[0-5][0-9](?::[0-5][0-9])?)?)"
)


class DailyAggregateClarification(ValueError):
    """The upstream caller must resolve the aggregate bindings."""


@dataclass(frozen=True)
class Stage2Measure:
    name: str
    operation: Literal["count", "count_distinct"]
    column: str | None = None


@dataclass(frozen=True)
class Stage2DailyAggregateCandidate:
    relation: Relation
    date_column: str
    measure_column: str
    rows: tuple[DailySumRow, ...]
    status: Literal["ready_offline"] = field(init=False, default="ready_offline")
    publication_allowed: Literal[False] = field(init=False, default=False)


def _identifier(value: object) -> bool:
    return isinstance(value, str) and bool(value) and "\x00" not in value


def _registered_columns(registry: RegisteredColumns, relation: Relation) -> Mapping[str, str]:
    if (not isinstance(registry, Mapping) or not isinstance(relation, tuple) or len(relation) != 2
            or not all(_identifier(part) for part in relation)):
        raise DailyAggregateClarification("registered_relation_required")
    columns = registry.get(relation)
    if not isinstance(columns, Mapping):
        raise DailyAggregateClarification("registered_relation_required")
    return columns


def _day_timezone(
    columns: Mapping[str, str], date_column: str, timezone: str | None,
) -> ZoneInfo | None:
    date_type = columns.get(date_column) if _identifier(date_column) else None
    if date_type == "date":
        if timezone is not None:
            raise DailyAggregateClarification("timezone_not_allowed_for_date")
        return None
    if not isinstance(date_type, str) or not _TIMESTAMPTZ_TYPE.fullmatch(date_type):
        raise DailyAggregateClarification("registered_postgres_date_required")
    if (not isinstance(timezone, str) or timezone in {"", "localtime", "posixrules"}
            or timezone.startswith(("posix/", "right/"))):
        raise DailyAggregateClarification("iana_timezone_required")
    try:
        return ZoneInfo(timezone)
    except (ValueError, ZoneInfoNotFoundError) as exc:
        raise DailyAggregateClarification("iana_timezone_required") from exc


def _validate_filter(
    columns: Mapping[str, str], filter_column: str | None, filter_value: str | None,
) -> None:
    if (filter_column is None) != (filter_value is None):
        raise DailyAggregateClarification("filter_column_and_value_required")
    if filter_column is None:
        return
    filter_type = columns.get(filter_column) if _identifier(filter_column) else None
    if not isinstance(filter_type, str) or not _TEXT_TYPE.fullmatch(filter_type):
        raise DailyAggregateClarification("registered_postgres_text_filter_required")
    if type(filter_value) is not str or "\x00" in filter_value:
        raise DailyAggregateClarification("invalid_text_filter_literal")


def _iso_day(value: object, row_number: int) -> str:
    if type(value) is date:
        return value.isoformat()
    if type(value) is str:
        try:
            if date.fromisoformat(value).isoformat() == value:
                return value
        except ValueError:
            pass
    raise ValueError(f"row {row_number}: invalid_iso_date")


def _local_day(value: object, zone: ZoneInfo, row_number: int) -> str:
    try:
        if type(value) is str and _OFFSET_TIMESTAMP.fullmatch(value):
            value = datetime.fromisoformat(value)
        if type(value) is datetime and value.utcoffset() is not None:
            return value.astimezone(UTC).astimezone(zone).date().isoformat()
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"row {row_number}: invalid_offset_timestamp") from exc
    raise ValueError(f"row {row_number}: invalid_offset_timestamp")


def _add_decimal(total: Decimal, value: Decimal) -> Decimal:
    # Reserve every place from the finest operand scale through a possible carry.
    exponent = min(total.as_tuple().exponent, value.as_tuple().exponent)
    precision = max(total.adjusted(), value.adjusted()) - exponent + 2
    context = Context(prec=precision, rounding=ROUND_HALF_EVEN, Emax=MAX_EMAX, Emin=MIN_EMIN, clamp=0,
                      traps=[Inexact, InvalidOperation, Overflow])
    return context.add(total, value)


def prepare_stage2_daily_aggregate(
    registry: RegisteredColumns,
    relation: Relation,
    silver_rows: Iterable[Mapping[str, object]],
    *,
    date_column: str,
    measure_column: str,
    timezone: str | None = None,
    filter_column: str | None = None,
    filter_value: str | None = None,
) -> Stage2DailyAggregateCandidate:
    """Sum a registered exact numeric column by calendar date.

    The trusted caller supplies a registry of PostgreSQL ``format_type`` names
    and verified, decoded Silver rows for that relation. DATE accepts Python
    dates or YYYY-MM-DD strings and forbids a timezone. Timestamp with time
    zone requires an IANA timezone for bucketing and accepts aware datetimes or
    strings with a full date, time to seconds, up to six fractional digits, and
    an explicit UTC offset or Z.

    Unresolved bindings raise DailyAggregateClarification before reading rows.
    An optional text equality filter skips nonmatching and null values. Missing
    or invalid filter values in a row raise ValueError. Rows that pass the
    filter require valid, non-null date and measure values. Integer columns
    require Python ints, and numeric columns accept ints and finite Decimals.
    Output contains observed days in ascending order, preserving the finest
    numeric scale observed for each day.
    """
    columns = _registered_columns(registry, relation)
    zone = _day_timezone(columns, date_column, timezone)
    measure_type = columns.get(measure_column) if _identifier(measure_column) else None
    if not isinstance(measure_type, str) or not (
        measure_type in _INTEGER_TYPES or _NUMERIC_TYPE.fullmatch(measure_type)
    ):
        raise DailyAggregateClarification("registered_exact_sum_measure_required")
    _validate_filter(columns, filter_column, filter_value)
    integer_measure = measure_type in _INTEGER_TYPES
    if (not isinstance(silver_rows, Iterable)
            or isinstance(silver_rows, (Mapping, str, bytes, bytearray))):
        raise ValueError("silver_rows_iterable_required")

    integer_totals: dict[str, int] = {}
    decimal_totals: dict[str, Decimal] = {}
    for row_number, row in enumerate(silver_rows, start=1):
        if not isinstance(row, Mapping):
            raise ValueError(f"row {row_number}: silver_row_mapping_required")
        if filter_column is not None:
            if filter_column not in row:
                raise ValueError(f"row {row_number}: filter_column_missing")
            actual = row[filter_column]
            if actual is None:
                continue
            if type(actual) is not str or "\x00" in actual:
                raise ValueError(f"row {row_number}: invalid_text_filter_value")
            if actual != filter_value:
                continue
        if date_column not in row or measure_column not in row:
            raise ValueError(f"row {row_number}: selected_column_missing")
        day_value, amount = row[date_column], row[measure_column]
        if day_value is None or amount is None:
            raise ValueError(f"row {row_number}: selected_value_null")
        day = _iso_day(day_value, row_number) if zone is None else _local_day(day_value, zone, row_number)
        if integer_measure and type(amount) is int:
            integer_totals[day] = integer_totals.get(day, 0) + amount
        elif not integer_measure and (type(amount) is int or type(amount) is Decimal):
            value = Decimal(amount)
            if not value.is_finite():
                raise ValueError(f"row {row_number}: invalid_exact_sum_value")
            previous = decimal_totals.get(day)
            decimal_totals[day] = value if previous is None else _add_decimal(previous, value)
        else:
            raise ValueError(f"row {row_number}: invalid_exact_sum_value")

    totals = integer_totals if integer_measure else decimal_totals
    rows = tuple(sorted(totals.items()))
    candidate = Stage2DailyAggregateCandidate(relation, date_column, measure_column, rows)
    verdict = gate_candidate_grain(tuple((day,) for day, _ in rows), on_unique=lambda _: candidate)
    if isinstance(verdict, FailedMartCandidate):
        raise ValueError(verdict.reason)
    return verdict


def validate_stage2_count_measures(
    columns: Mapping[str, str], measures: tuple[Stage2Measure, ...],
) -> None:
    """Raise DailyAggregateClarification for unresolved count measure bindings."""
    if not isinstance(measures, tuple) or not measures:
        raise DailyAggregateClarification("count_measures_required")

    names: set[str] = set()
    for measure in measures:
        if (not isinstance(measure, Stage2Measure) or type(measure.name) is not str
                or not _MEASURE_NAME.fullmatch(measure.name) or measure.name == "day"):
            raise DailyAggregateClarification("invalid_count_measure")
        if measure.name in names:
            raise DailyAggregateClarification("duplicate_count_measure_name")
        names.add(measure.name)

        if type(measure.operation) is not str:
            raise DailyAggregateClarification("unsupported_count_operation")
        if measure.operation == "count":
            if measure.column is not None:
                raise DailyAggregateClarification("count_column_not_allowed")
        elif measure.operation == "count_distinct":
            column = measure.column
            column_type = columns.get(column) if column is not None and _identifier(column) else None
            if not isinstance(column_type, str) or not (
                column_type in _INTEGER_TYPES or column_type == "date"
                or _NUMERIC_TYPE.fullmatch(column_type) or _TEXT_TYPE.fullmatch(column_type)
            ):
                raise DailyAggregateClarification("registered_scalar_distinct_column_required")
        else:
            raise DailyAggregateClarification("unsupported_count_operation")


def _distinct_key(value: object, column_type: str, row_number: int) -> int | Decimal | str:
    if column_type in _INTEGER_TYPES:
        if type(value) is int:
            return value
    elif column_type == "date":
        return _iso_day(value, row_number)
    elif _NUMERIC_TYPE.fullmatch(column_type):
        if type(value) is int or (type(value) is Decimal and value.is_finite()):
            return value
    elif type(value) is str and "\x00" not in value:
        return value
    raise ValueError(f"row {row_number}: invalid_distinct_value")


def prepare_stage2_daily_counts(
    registry: RegisteredColumns,
    relation: Relation,
    silver_rows: Iterable[Mapping[str, object]],
    *,
    date_column: str,
    measures: tuple[Stage2Measure, ...],
    timezone: str | None = None,
    filter_column: str | None = None,
    filter_value: str | None = None,
) -> tuple[tuple[str, dict[str, int]], ...]:
    """Count filtered Silver rows by observed calendar day in ascending order.

    Bindings are validated before reading rows. Each matching row requires a
    valid non-null day. COUNT(*) counts every matching row, and COUNT(DISTINCT
    column) omits nulls and reports zero for an observed day with only nulls.
    """
    columns = _registered_columns(registry, relation)
    zone = _day_timezone(columns, date_column, timezone)
    validate_stage2_count_measures(columns, measures)
    _validate_filter(columns, filter_column, filter_value)
    distinct_columns = {
        measure.column: columns[measure.column] for measure in measures if measure.column is not None
    }
    if (not isinstance(silver_rows, Iterable)
            or isinstance(silver_rows, (Mapping, str, bytes, bytearray))):
        raise ValueError("silver_rows_iterable_required")

    row_counts: dict[str, int] = {}
    distinct_values: dict[tuple[str, str], set[int | Decimal | str]] = {}
    for row_number, row in enumerate(silver_rows, start=1):
        if not isinstance(row, Mapping):
            raise ValueError(f"row {row_number}: silver_row_mapping_required")
        if filter_column is not None:
            if filter_column not in row:
                raise ValueError(f"row {row_number}: filter_column_missing")
            actual = row[filter_column]
            if actual is None:
                continue
            if type(actual) is not str or "\x00" in actual:
                raise ValueError(f"row {row_number}: invalid_text_filter_value")
            if actual != filter_value:
                continue
        if date_column not in row:
            raise ValueError(f"row {row_number}: selected_column_missing")
        day_value = row[date_column]
        if day_value is None:
            raise ValueError(f"row {row_number}: selected_value_null")
        day = _iso_day(day_value, row_number) if zone is None else _local_day(day_value, zone, row_number)
        row_counts[day] = row_counts.get(day, 0) + 1
        for column, column_type in distinct_columns.items():
            if column not in row:
                raise ValueError(f"row {row_number}: selected_column_missing")
            value = row[column]
            if value is not None:
                key = _distinct_key(value, column_type, row_number)
                distinct_values.setdefault((day, column), set()).add(key)

    return tuple(
        (day, {
            measure.name: (
                row_counts[day] if measure.column is None else len(distinct_values.get((day, measure.column), ()))
            )
            for measure in measures
        })
        for day in sorted(row_counts)
    )
