"""Build daily counts and average elapsed durations from verified Silver rows."""

from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from typing import Literal
from zoneinfo import ZoneInfo

from .stage2_daily_aggregate import (
    DailyAggregateClarification,
    RegisteredColumns,
    Relation,
    Stage2Measure,
    _MEASURE_NAME,
    _OFFSET_TIMESTAMP,
    _TIMESTAMPTZ_TYPE,
    _day_timezone,
    _distinct_key,
    _identifier,
    _iso_day,
    _local_day,
    _registered_columns,
    validate_stage2_count_measures,
)
from .stage2_grouped_ratio import _six_place_ratio


_SECONDS_PER_UNIT = {"seconds": 1, "minutes": 60, "hours": 3600}

type _Scalar = int | Decimal | str


@dataclass(frozen=True)
class DurationMeasure:
    name: str
    start_column: str
    end_column: str
    unit: Literal["seconds", "minutes", "hours"]


@dataclass(frozen=True)
class DailyDurationPlan:
    day_column: str
    timezone: str | None
    group_columns: tuple[str, ...]
    distinct_column: str
    duration: DurationMeasure


@dataclass
class _GroupTotals:
    users: set[_Scalar] = field(default_factory=set)
    play_count: int = 0
    duration_count: int = 0
    elapsed_microseconds: int = 0

    def average(self, seconds_per_unit: int) -> Decimal | None:
        denominator = self.duration_count * seconds_per_unit * 1_000_000
        average = _six_place_ratio(abs(self.elapsed_microseconds), denominator)
        if average is not None and not average.is_zero() and self.elapsed_microseconds < 0:
            return average.copy_negate()
        return average


def _validate_plan(columns: Mapping[str, str], plan: DailyDurationPlan) -> ZoneInfo | None:
    if not isinstance(columns, Mapping) or not isinstance(plan, DailyDurationPlan):
        raise DailyAggregateClarification("daily_duration_plan_required")
    zone = _day_timezone(columns, plan.day_column, plan.timezone)
    if not isinstance(plan.group_columns, tuple):
        raise DailyAggregateClarification("group_columns_tuple_required")
    validate_stage2_count_measures(columns, (
        Stage2Measure("unique_users", "count_distinct", plan.distinct_column),
        *(Stage2Measure(f"group_{index}", "count_distinct", column)
          for index, column in enumerate(plan.group_columns)),
    ))

    duration = plan.duration
    if (not isinstance(duration, DurationMeasure) or type(duration.name) is not str
            or not _MEASURE_NAME.fullmatch(duration.name)):
        raise DailyAggregateClarification("invalid_duration_measure_name")
    output_names = {"day", "unique_users", "play_count", duration.name, *plan.group_columns}
    if len(output_names) != 4 + len(plan.group_columns):
        raise DailyAggregateClarification("duration_output_alias_collision")
    if type(duration.unit) is not str or duration.unit not in _SECONDS_PER_UNIT:
        raise DailyAggregateClarification("unsupported_duration_unit")
    for column in (duration.start_column, duration.end_column):
        column_type = columns.get(column) if _identifier(column) else None
        if not isinstance(column_type, str) or not _TIMESTAMPTZ_TYPE.fullmatch(column_type):
            raise DailyAggregateClarification("registered_duration_timestamp_required")
    return zone


def validate_stage2_duration_plan(columns: Mapping[str, str], plan: DailyDurationPlan) -> None:
    """Raise DailyAggregateClarification for invalid registered bindings or aliases."""
    _validate_plan(columns, plan)


def _utc_endpoint(value: object, row_number: int) -> datetime | None:
    if value is None:
        return None
    try:
        if type(value) is str and _OFFSET_TIMESTAMP.fullmatch(value):
            value = datetime.fromisoformat(value)
        if type(value) is datetime and value.utcoffset() is not None:
            return value.astimezone(UTC)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"row {row_number}: invalid_offset_timestamp") from exc
    raise ValueError(f"row {row_number}: invalid_offset_timestamp")


def prepare_stage2_daily_duration(
    registry: RegisteredColumns,
    relation: Relation,
    silver_rows: Iterable[Mapping[str, object]],
    *,
    plan: DailyDurationPlan,
) -> tuple[dict[str, _Scalar | None], ...]:
    """Aggregate observed days and groups, ordered by key with nulls last.

    Every row contributes to play count and every non-null user participates in
    the distinct count. The average uses signed UTC elapsed time from rows with
    both endpoints and rounds once to six decimal places, half up.
    """
    columns = _registered_columns(registry, relation)
    zone = _validate_plan(columns, plan)
    if (not isinstance(silver_rows, Iterable)
            or isinstance(silver_rows, (Mapping, str, bytes, bytearray))):
        raise ValueError("silver_rows_iterable_required")

    duration = plan.duration
    value_types = {column: columns[column] for column in (*plan.group_columns, plan.distinct_column)}
    required = {plan.day_column, duration.start_column, duration.end_column, *value_types}
    groups: defaultdict[tuple[_Scalar | None, ...], _GroupTotals] = defaultdict(_GroupTotals)
    for row_number, row in enumerate(silver_rows, start=1):
        if not isinstance(row, Mapping):
            raise ValueError(f"row {row_number}: silver_row_mapping_required")
        if any(column not in row for column in required):
            raise ValueError(f"row {row_number}: selected_column_missing")
        day_value = row[plan.day_column]
        if day_value is None:
            raise ValueError(f"row {row_number}: selected_value_null")
        day = _iso_day(day_value, row_number) if zone is None else _local_day(day_value, zone, row_number)
        values: dict[str, _Scalar | None] = {}
        for column, column_type in value_types.items():
            value = row[column]
            values[column] = None if value is None else _distinct_key(value, column_type, row_number)

        totals = groups[day, *(values[column] for column in plan.group_columns)]
        totals.play_count += 1
        user = values[plan.distinct_column]
        if user is not None:
            totals.users.add(user)

        start = _utc_endpoint(row[duration.start_column], row_number)
        end = _utc_endpoint(row[duration.end_column], row_number)
        if start is not None and end is not None:
            elapsed = end - start
            elapsed_seconds = elapsed.days * 86_400 + elapsed.seconds
            totals.elapsed_microseconds += elapsed_seconds * 1_000_000 + elapsed.microseconds
            totals.duration_count += 1

    seconds_per_unit = _SECONDS_PER_UNIT[duration.unit]
    result = []
    for key in sorted(groups, key=lambda key: tuple((value is None, value) for value in key)):
        day, *group_values = key
        totals = groups[key]
        result.append({
            "day": day,
            **dict(zip(plan.group_columns, group_values)),
            "unique_users": len(totals.users),
            "play_count": totals.play_count,
            duration.name: totals.average(seconds_per_unit),
        })
    return tuple(result)
