"""Eagerly summarize registered child relations at the anchor's grain."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
import re
from typing import TypeGuard, cast

from .stage2_daily_aggregate import (
    _INTEGER_TYPES,
    _NUMERIC_TYPE,
    _TEXT_TYPE,
    _TIMESTAMPTZ_TYPE,
    _add_decimal,
    _distinct_key,
    _validate_filter,
)
from .stage2_daily_duration import _utc_endpoint


_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_OPERATIONS = frozenset({"count", "sum", "max_timestamp", "sum_elapsed_seconds"})

type _Columns = Mapping[str, Mapping[str, str]]
type _Edges = frozenset[tuple[str, str, str, str]]
type _Key = int | Decimal | str
type _Row = Mapping[str, object]
type _Totals = dict[str, int | Decimal | datetime | None]


@dataclass(frozen=True)
class JoinMeasure:
    name: str
    operation: str
    column: str | None = None
    end_column: str | None = None


@dataclass(frozen=True)
class JoinBranch:
    relation: str
    foreign_key: str
    group_key: tuple[str, ...]
    measures: tuple[JoinMeasure, ...]
    filter_column: str | None = None
    filter_value: str | None = None


@dataclass(frozen=True)
class JoinPlan:
    anchor_relation: str
    anchor_key: str
    attributes: tuple[str, ...]
    branches: tuple[JoinBranch, ...]


def _identifier(value: object) -> TypeGuard[str]:
    return type(value) is str and _IDENTIFIER.fullmatch(value) is not None


def _relation_columns(columns: _Columns, relation: str) -> Mapping[str, str]:
    if type(relation) is not str or not all(_identifier(part) for part in relation.split(".")):
        raise ValueError("invalid_relation_identifier")
    registered = columns.get(relation)
    if not isinstance(registered, Mapping):
        raise ValueError("unregistered_relation")
    return registered


def _column_type(columns: Mapping[str, str], column: str | None) -> str:
    if not _identifier(column):
        raise ValueError("invalid_column_identifier")
    column_type = columns.get(column)
    if type(column_type) is not str or not column_type:
        raise ValueError("unregistered_column")
    return column_type


def _key_family(column_type: str) -> str:
    if column_type in _INTEGER_TYPES:
        return "integer"
    if _NUMERIC_TYPE.fullmatch(column_type):
        return "numeric"
    if _TEXT_TYPE.fullmatch(column_type):
        return "text"
    raise ValueError("unsupported_key_type")


def _measure_columns(columns: Mapping[str, str], measure: JoinMeasure) -> tuple[str, ...]:
    operation = measure.operation
    if type(operation) is not str or operation not in _OPERATIONS:
        raise ValueError("unsupported_join_operation")
    if operation != "sum_elapsed_seconds" and measure.end_column is not None:
        raise ValueError("unexpected_end_column")
    if operation == "count":
        if measure.column is not None:
            raise ValueError("count_column_not_allowed")
        return ()

    column_type = _column_type(columns, measure.column)
    if operation == "sum":
        if column_type not in _INTEGER_TYPES and not _NUMERIC_TYPE.fullmatch(column_type):
            raise ValueError("exact_sum_column_required")
    elif not _TIMESTAMPTZ_TYPE.fullmatch(column_type):
        raise ValueError("timestamp_with_time_zone_required")

    if operation == "sum_elapsed_seconds":
        if not _TIMESTAMPTZ_TYPE.fullmatch(_column_type(columns, measure.end_column)):
            raise ValueError("timestamp_with_time_zone_required")
        return cast(str, measure.column), cast(str, measure.end_column)
    return (cast(str, measure.column),)


def validate_join_plan(
    columns: _Columns,
    primary_keys: Mapping[str, str],
    edges: _Edges,
    plan: JoinPlan,
) -> dict[str, tuple[str, ...]]:
    """Validate bindings and return the required raw columns in projection order.

    Keys must use registered PostgreSQL integer, exact numeric, or text types.
    Each FK must use the same type family as its anchor PK.
    """
    if not isinstance(columns, Mapping) or not isinstance(primary_keys, Mapping) or not isinstance(edges, frozenset):
        raise ValueError("invalid_join_registry")
    if (not isinstance(plan, JoinPlan) or not isinstance(plan.attributes, tuple)
            or not isinstance(plan.branches, tuple)):
        raise ValueError("invalid_join_plan")
    anchor_relation = plan.anchor_relation
    anchor_columns = _relation_columns(columns, anchor_relation)
    anchor_family = _key_family(_column_type(anchor_columns, plan.anchor_key))
    if primary_keys.get(anchor_relation) != plan.anchor_key:
        raise ValueError("anchor_primary_key_required")

    output_names = {plan.anchor_key}
    for attribute in plan.attributes:
        _column_type(anchor_columns, attribute)
        if attribute in output_names:
            raise ValueError("duplicate_output_alias")
        output_names.add(attribute)
    projection = {anchor_relation: (plan.anchor_key, *plan.attributes)}

    for branch in plan.branches:
        if not isinstance(branch, JoinBranch):
            raise ValueError("invalid_join_branch")
        branch_columns = _relation_columns(columns, branch.relation)
        if branch.relation in projection:
            raise ValueError("duplicate_branch_relation")
        primary_key = primary_keys.get(branch.relation)
        if primary_key is None:
            raise ValueError("branch_primary_key_required")
        _key_family(_column_type(branch_columns, primary_key))
        foreign_family = _key_family(_column_type(branch_columns, branch.foreign_key))
        if foreign_family != anchor_family:
            raise ValueError("incompatible_foreign_key_type")
        if (branch.relation, branch.foreign_key, anchor_relation, plan.anchor_key) not in edges:
            raise ValueError("unregistered_foreign_key_edge")
        if type(branch.group_key) is not tuple or branch.group_key != (branch.foreign_key,):
            raise ValueError("branch_group_key_must_equal_foreign_key")
        if not isinstance(branch.measures, tuple) or not branch.measures:
            raise ValueError("branch_measures_required")

        selected = [primary_key, branch.foreign_key]
        if branch.filter_column is not None:
            _column_type(branch_columns, branch.filter_column)
            selected.append(branch.filter_column)
        _validate_filter(branch_columns, branch.filter_column, branch.filter_value)
        for measure in branch.measures:
            if not isinstance(measure, JoinMeasure) or not _identifier(measure.name):
                raise ValueError("invalid_measure_alias")
            if measure.name in output_names:
                raise ValueError("duplicate_output_alias")
            output_names.add(measure.name)
            selected.extend(_measure_columns(branch_columns, measure))
        projection[branch.relation] = tuple(dict.fromkeys(selected))
    return projection


def index_unique_summaries(
    summaries: Iterable[tuple[_Key, _Row]],
) -> dict[_Key, _Row]:
    """Index keyed summaries after checking their one-row-per-anchor grain."""
    index: dict[_Key, _Row] = {}
    for key, summary in summaries:
        if key is None:
            raise ValueError("null_summary_key")
        if key in index:
            raise ValueError("duplicate_summary_key")
        index[key] = summary
    return index


def _read(row: _Row, column: str, row_number: int) -> object:
    if column not in row:
        raise ValueError(f"row {row_number}: selected_column_missing")
    return row[column]


def _read_key(row: _Row, column: str, column_type: str, row_number: int) -> _Key:
    value = _read(row, column, row_number)
    if value is None:
        raise ValueError(f"row {row_number}: null_key")
    try:
        return _distinct_key(value, column_type, row_number)
    except ValueError as exc:
        raise ValueError(f"row {row_number}: invalid_key_value") from exc


def _primary_rows(
    rows: Iterable[_Row], primary_key: str, column_type: str,
) -> Iterable[tuple[int, _Key, _Row]]:
    if not isinstance(rows, Iterable) or isinstance(rows, (Mapping, str, bytes, bytearray)):
        raise ValueError("relation_rows_iterable_required")
    seen: set[_Key] = set()
    for row_number, row in enumerate(rows, start=1):
        if not isinstance(row, Mapping):
            raise ValueError(f"row {row_number}: row_mapping_required")
        key = _read_key(row, primary_key, column_type, row_number)
        if key in seen:
            raise ValueError(f"row {row_number}: duplicate_primary_key")
        seen.add(key)
        yield row_number, key, row


def _accumulate(
    totals: _Totals, measure: JoinMeasure, columns: Mapping[str, str], row: _Row, row_number: int,
) -> None:
    name, operation = measure.name, measure.operation
    previous = totals.get(name)
    if operation == "count":
        totals[name] = (cast(int | None, previous) or 0) + 1
        return

    # The validated plan fixes each accumulator's operand columns and type.
    column = cast(str, measure.column)
    value = _read(row, column, row_number)
    if operation == "sum":
        if value is None:
            return
        if columns[column] in _INTEGER_TYPES and type(value) is int:
            totals[name] = (cast(int | None, previous) or 0) + value
        elif _NUMERIC_TYPE.fullmatch(columns[column]) and (
            type(value) is int or (type(value) is Decimal and value.is_finite())
        ):
            amount = Decimal(value)
            totals[name] = amount if previous is None else _add_decimal(cast(Decimal, previous), amount)
        else:
            raise ValueError(f"row {row_number}: invalid_exact_sum_value")
        return

    timestamp = _utc_endpoint(value, row_number)
    if operation == "max_timestamp":
        if timestamp is not None and (previous is None or timestamp > cast(datetime, previous)):
            totals[name] = timestamp
        return

    end = _utc_endpoint(_read(row, cast(str, measure.end_column), row_number), row_number)
    if timestamp is not None and end is not None:
        delta = end - timestamp
        microseconds = (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds
        totals[name] = (cast(int | None, previous) or 0) + microseconds


def _finish(measure: JoinMeasure, total: int | Decimal | datetime | None) -> object:
    if total is None:
        return None if measure.operation == "max_timestamp" else 0
    if measure.operation == "max_timestamp":
        return cast(datetime, total).isoformat()
    if measure.operation == "sum_elapsed_seconds":
        sign, digits, _ = Decimal(cast(int, total)).as_tuple()
        return Decimal((sign, digits, -6))
    return total


def _summarize_branch(
    columns: Mapping[str, str], primary_key: str, branch: JoinBranch,
    rows: Iterable[_Row], anchors: Mapping[_Key, _Row],
) -> Iterable[tuple[_Key, _Row]]:
    groups: dict[_Key, _Totals] = {}
    for row_number, _, row in _primary_rows(rows, primary_key, columns[primary_key]):
        key = _read_key(row, branch.foreign_key, columns[branch.foreign_key], row_number)
        if key not in anchors:
            raise ValueError(f"row {row_number}: orphan_foreign_key")
        if branch.filter_column is not None:
            value = _read(row, branch.filter_column, row_number)
            if value is not None and (type(value) is not str or "\x00" in value):
                raise ValueError(f"row {row_number}: invalid_text_filter_value")
            if value != branch.filter_value:
                continue
        totals = groups.setdefault(key, {})
        for measure in branch.measures:
            _accumulate(totals, measure, columns, row, row_number)

    for key, totals in groups.items():
        yield key, {measure.name: _finish(measure, totals.get(measure.name)) for measure in branch.measures}


def prepare_preaggregate_join(
    columns: _Columns,
    primary_keys: Mapping[str, str],
    edges: _Edges,
    plan: JoinPlan,
    rows: Mapping[str, Iterable[_Row]],
) -> tuple[dict[str, object], ...]:
    """Return one row per anchor in input order, with each child summarized independently.

    Supply an iterable for each projected relation, including empty relations.
    Counts include all matching child rows. Sums and maxima skip null inputs,
    and elapsed sums use pairs of non-null endpoints. Anchor attributes retain
    their supplied values.
    """
    projection = validate_join_plan(columns, primary_keys, edges, plan)
    if not isinstance(rows, Mapping) or rows.keys() != projection.keys():
        raise ValueError("projected_relation_rows_required")

    anchor_key_type = columns[plan.anchor_relation][plan.anchor_key]
    anchors = {
        key: {column: _read(row, column, row_number) for column in projection[plan.anchor_relation]}
        for row_number, key, row in _primary_rows(rows[plan.anchor_relation], plan.anchor_key, anchor_key_type)
    }
    summaries = [
        index_unique_summaries(_summarize_branch(
            columns[branch.relation], primary_keys[branch.relation], branch, rows[branch.relation], anchors,
        ))
        for branch in plan.branches
    ]
    for branch, index in zip(plan.branches, summaries, strict=True):
        defaults = {measure.name: _finish(measure, None) for measure in branch.measures}
        for key, anchor in anchors.items():
            anchor.update(index.get(key, defaults))
    return tuple(anchors.values())
