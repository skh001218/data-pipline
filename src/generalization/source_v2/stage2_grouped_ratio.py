"""Build grouped daily counts and ratios from caller-verified Silver rows."""

from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from decimal import Decimal
from zoneinfo import ZoneInfo

from .stage2_daily_aggregate import (
    DailyAggregateClarification,
    RegisteredColumns,
    Relation,
    Stage2Measure,
    _MEASURE_NAME,
    _TIMESTAMPTZ_TYPE,
    _day_timezone,
    _distinct_key,
    _identifier,
    _iso_day,
    _local_day,
    _registered_columns,
    _validate_filter,
    validate_stage2_count_measures,
)


@dataclass(frozen=True)
class GroupedRatio:
    name: str
    column: str
    value: str


@dataclass(frozen=True)
class GroupedDailyPlan:
    day_column: str
    timezone: str | None
    group_columns: tuple[str, ...]
    distinct_column: str
    ended_column: str
    ratios: tuple[GroupedRatio, ...]


type _Scalar = int | Decimal | str


@dataclass
class _GroupTotals:
    users: set[_Scalar] = field(default_factory=set)
    ended_count: int = 0
    numerators: Counter[str] = field(default_factory=Counter)


def _validate_plan(columns: Mapping[str, str], plan: GroupedDailyPlan) -> ZoneInfo | None:
    if not isinstance(columns, Mapping) or not isinstance(plan, GroupedDailyPlan):
        raise DailyAggregateClarification("grouped_daily_plan_required")
    zone = _day_timezone(columns, plan.day_column, plan.timezone)
    if not isinstance(plan.group_columns, tuple) or len(plan.group_columns) < 2:
        raise DailyAggregateClarification("at_least_two_group_columns_required")
    validate_stage2_count_measures(columns, (
        Stage2Measure("unique_users", "count_distinct", plan.distinct_column),
        *(Stage2Measure(f"group_{index}", "count_distinct", column)
          for index, column in enumerate(plan.group_columns)),
    ))

    output_names = {"day", "unique_users", "ended_count", *plan.group_columns}
    if len(output_names) != 3 + len(plan.group_columns):
        raise DailyAggregateClarification("grouped_output_alias_collision")

    ended_type = columns.get(plan.ended_column) if _identifier(plan.ended_column) else None
    if not isinstance(ended_type, str) or not _TIMESTAMPTZ_TYPE.fullmatch(ended_type):
        raise DailyAggregateClarification("registered_completion_timestamp_required")
    if not isinstance(plan.ratios, tuple) or not plan.ratios:
        raise DailyAggregateClarification("grouped_ratios_required")

    for ratio in plan.ratios:
        if (not isinstance(ratio, GroupedRatio) or type(ratio.name) is not str
                or not _MEASURE_NAME.fullmatch(ratio.name)):
            raise DailyAggregateClarification("invalid_grouped_ratio_name")
        aliases = {ratio.name, f"{ratio.name}_numerator"}
        if output_names & aliases:
            raise DailyAggregateClarification("grouped_output_alias_collision")
        output_names.update(aliases)
        if ratio.column is None or ratio.value is None:
            raise DailyAggregateClarification("filter_column_and_value_required")
        _validate_filter(columns, ratio.column, ratio.value)
    return zone


def validate_stage2_grouped_plan(columns: Mapping[str, str], plan: GroupedDailyPlan) -> None:
    """Raise DailyAggregateClarification for invalid registered bindings or aliases."""
    _validate_plan(columns, plan)


def _six_place_ratio(numerator: int, denominator: int) -> Decimal | None:
    if denominator == 0:
        return None
    # Round the exact scaled fraction half up with integer arithmetic.
    millionths, remainder = divmod(numerator * 1_000_000, denominator)
    millionths += int(2 * remainder >= denominator)
    whole, fraction = divmod(millionths, 1_000_000)
    return Decimal(f"{whole}.{fraction:06d}")


def prepare_stage2_grouped_ratio(
    registry: RegisteredColumns,
    relation: Relation,
    silver_rows: Iterable[Mapping[str, object]],
    *,
    plan: GroupedDailyPlan,
) -> tuple[dict[str, _Scalar | None], ...]:
    """Aggregate every started row by local start day and its group values.

    Non-null users are counted distinctly across all rows in each group.
    A valid non-null completion timestamp adds one to the shared denominator.
    Each ratio counts completed rows whose category equals its text literal.
    Observed groups sort by day and then by the configured columns, nulls last.
    """
    columns = _registered_columns(registry, relation)
    zone = _validate_plan(columns, plan)
    if (not isinstance(silver_rows, Iterable)
            or isinstance(silver_rows, (Mapping, str, bytes, bytearray))):
        raise ValueError("silver_rows_iterable_required")

    value_types = {
        column: columns[column] for column in (
            *plan.group_columns, plan.distinct_column, *(ratio.column for ratio in plan.ratios),
        )
    }
    required = {plan.day_column, plan.ended_column, *value_types}
    completion_zone = ZoneInfo("UTC")
    groups: defaultdict[tuple[_Scalar | None, ...], _GroupTotals] = defaultdict(_GroupTotals)
    for row_number, row in enumerate(silver_rows, start=1):
        if not isinstance(row, Mapping):
            raise ValueError(f"row {row_number}: silver_row_mapping_required")
        if any(column not in row for column in required):
            raise ValueError(f"row {row_number}: selected_column_missing")
        start = row[plan.day_column]
        if start is None:
            raise ValueError(f"row {row_number}: selected_value_null")
        day = _iso_day(start, row_number) if zone is None else _local_day(start, zone, row_number)
        values: dict[str, _Scalar | None] = {}
        for column, column_type in value_types.items():
            value = row[column]
            values[column] = None if value is None else _distinct_key(value, column_type, row_number)
        totals = groups[day, *(values[column] for column in plan.group_columns)]
        user = values[plan.distinct_column]
        if user is not None:
            totals.users.add(user)

        completion = row[plan.ended_column]
        if completion is not None:
            _local_day(completion, completion_zone, row_number)
            totals.ended_count += 1
            for ratio in plan.ratios:
                if values[ratio.column] == ratio.value:
                    totals.numerators[ratio.name] += 1

    result = []
    for key in sorted(groups, key=lambda key: tuple((value is None, value) for value in key)):
        day, *group_values = key
        totals = groups[key]
        output = {
            "day": day,
            **dict(zip(plan.group_columns, group_values)),
            "unique_users": len(totals.users),
            "ended_count": totals.ended_count,
        }
        for ratio in plan.ratios:
            numerator = totals.numerators[ratio.name]
            output[ratio.name] = _six_place_ratio(numerator, totals.ended_count)
            output[f"{ratio.name}_numerator"] = numerator
        result.append(output)
    return tuple(result)
