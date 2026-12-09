"""Sum exact measures by day and category from caller-attested source rows."""

from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from decimal import Decimal

from .stage2_daily_aggregate import (
    DailyAggregateClarification,
    _INTEGER_TYPES,
    _NUMERIC_TYPE,
    _OFFSET_TIMESTAMP,
    _TEXT_TYPE,
    _add_decimal,
    _day_timezone,
    _identifier,
    _iso_day,
    _local_day,
    _validate_filter,
)


type CategorySumRow = tuple[str, str, Decimal]


def _offset_timestamp(value: object, row_number: int) -> datetime:
    if type(value) is datetime:
        return value
    if type(value) is str and _OFFSET_TIMESTAMP.fullmatch(value):
        try:
            return datetime.fromisoformat(value)
        except ValueError as exc:
            raise ValueError(f"row {row_number}: invalid_offset_timestamp") from exc
    raise ValueError(f"row {row_number}: invalid_offset_timestamp")


def _nullable_text(value: object, row_number: int, error: str) -> str | None:
    if value is None or (type(value) is str and "\x00" not in value):
        return value
    raise ValueError(f"row {row_number}: {error}")


def prepare_stage2_category_sum(
    columns: Mapping[str, str],
    rows: Iterable[Mapping[str, object]],
    *,
    date_column: str,
    category_column: str,
    measure_column: str,
    timezone: str | None = None,
    filter_column: str | None = None,
    filter_value: str | None = None,
) -> tuple[tuple[CategorySumRow, ...], datetime]:
    """Return exact Decimal totals sorted by calendar day and literal category.

    The caller supplies registered PostgreSQL types and already-attested rows.
    Every selected field must be present, and every non-NULL value is validated
    before filtering. A NULL date, category, or measure omits the row from the
    totals. A NULL filter value also omits the row when a filter is configured.
    Categories retain their original case and whitespace, including empty text.

    The watermark is the latest non-NULL date across all source rows, including
    rows omitted from the totals. DATE maps to UTC midnight. TIMESTAMPTZ values
    compare by UTC instant and retain the winning source offset and precision.
    An input without a non-NULL date cannot establish a watermark and raises.
    """
    if not isinstance(columns, Mapping):
        raise DailyAggregateClarification("registered_columns_required")
    zone = _day_timezone(columns, date_column, timezone)
    category_type = columns.get(category_column) if _identifier(category_column) else None
    if not isinstance(category_type, str) or not _TEXT_TYPE.fullmatch(category_type):
        raise DailyAggregateClarification("registered_postgres_text_category_required")
    measure_type = columns.get(measure_column) if _identifier(measure_column) else None
    if not isinstance(measure_type, str) or not (
        measure_type in _INTEGER_TYPES or _NUMERIC_TYPE.fullmatch(measure_type)
    ):
        raise DailyAggregateClarification("registered_exact_sum_measure_required")
    _validate_filter(columns, filter_column, filter_value)
    if not isinstance(rows, Iterable) or isinstance(rows, (Mapping, str, bytes, bytearray)):
        raise ValueError("silver_rows_iterable_required")

    integer_measure = measure_type in _INTEGER_TYPES
    required = {date_column, category_column, measure_column}
    if filter_column is not None:
        required.add(filter_column)
    totals: dict[tuple[str, str], Decimal] = {}
    data_as_of = latest_instant = None
    for row_number, row in enumerate(rows, start=1):
        if not isinstance(row, Mapping):
            raise ValueError(f"row {row_number}: silver_row_mapping_required")
        if any(column not in row for column in required):
            raise ValueError(f"row {row_number}: selected_column_missing")
        category = _nullable_text(row[category_column], row_number, "invalid_text_category_value")
        actual = None if filter_column is None else _nullable_text(
            row[filter_column], row_number, "invalid_text_filter_value",
        )
        amount = row[measure_column]
        if amount is not None and not (
            type(amount) is int or (not integer_measure and type(amount) is Decimal and amount.is_finite())
        ):
            raise ValueError(f"row {row_number}: invalid_exact_sum_value")

        day_value = row[date_column]
        if day_value is None:
            continue
        if zone is None:
            day = _iso_day(day_value, row_number)
            timestamp = datetime.fromisoformat(day).replace(tzinfo=UTC)
        else:
            timestamp = _offset_timestamp(day_value, row_number)
            day = _local_day(timestamp, zone, row_number)
        instant = timestamp.astimezone(UTC)
        if latest_instant is None or instant > latest_instant:
            data_as_of, latest_instant = timestamp, instant

        if category is None or amount is None or actual != filter_value:
            continue
        key = day, category
        value = Decimal(amount)
        previous = totals.get(key)
        totals[key] = value if previous is None else _add_decimal(previous, value)

    if data_as_of is None:
        raise ValueError("source_date_watermark_required")
    return tuple((day, category, total) for (day, category), total in sorted(totals.items())), data_as_of
