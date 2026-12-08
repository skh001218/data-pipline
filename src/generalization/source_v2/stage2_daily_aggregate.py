"""Build an offline daily SUM candidate from caller-verified Silver rows."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import date
from decimal import MAX_EMAX, MIN_EMIN, ROUND_HALF_EVEN, Context, Decimal, Inexact, InvalidOperation, Overflow
import re
from typing import Literal

from .mart_candidate_gate import FailedMartCandidate, gate_candidate_grain


type Relation = tuple[str, str]  # PostgreSQL schema and table, as literal names.
type RegisteredColumns = Mapping[Relation, Mapping[str, str]]
type DailySumRow = tuple[str, int | Decimal]

_INTEGER_TYPES = frozenset({"smallint", "integer", "bigint"})
_NUMERIC_TYPE = re.compile(r"numeric(?:\([1-9][0-9]*,-?[0-9]+\))?")


class DailyAggregateClarification(ValueError):
    """The upstream caller must resolve the relation or selected column type."""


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


def _measure_type(
    registry: RegisteredColumns, relation: Relation, date_column: str, measure_column: str,
) -> str:
    if (not isinstance(registry, Mapping) or not isinstance(relation, tuple) or len(relation) != 2
            or not all(_identifier(part) for part in relation)):
        raise DailyAggregateClarification("registered_relation_required")
    columns = registry.get(relation)
    if not isinstance(columns, Mapping):
        raise DailyAggregateClarification("registered_relation_required")
    if not _identifier(date_column) or columns.get(date_column) != "date":
        raise DailyAggregateClarification("registered_postgres_date_required")
    measure_type = columns.get(measure_column) if _identifier(measure_column) else None
    if not isinstance(measure_type, str) or not (
        measure_type in _INTEGER_TYPES or _NUMERIC_TYPE.fullmatch(measure_type)
    ):
        raise DailyAggregateClarification("registered_exact_sum_measure_required")
    return measure_type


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
) -> Stage2DailyAggregateCandidate:
    """Sum a registered column by a registered PostgreSQL DATE column.

    The trusted caller supplies a registry of PostgreSQL ``format_type`` names
    and the verified, decoded Silver rows for the same selected relation. Dates
    are Python dates or canonical YYYY-MM-DD strings. Integer columns require
    Python ints, and numeric columns accept ints and finite Decimals.

    Unresolved bindings raise DailyAggregateClarification before reading rows.
    Missing, null or invalid selected values raise ValueError. Empty input
    succeeds with no rows. Output contains observed days in ascending order.
    Numeric sums preserve the finest scale observed for each day.
    """
    measure_type = _measure_type(registry, relation, date_column, measure_column)
    integer_measure = measure_type in _INTEGER_TYPES
    if (not isinstance(silver_rows, Iterable)
            or isinstance(silver_rows, (Mapping, str, bytes, bytearray))):
        raise ValueError("silver_rows_iterable_required")

    integer_totals: dict[str, int] = {}
    decimal_totals: dict[str, Decimal] = {}
    for row_number, row in enumerate(silver_rows, start=1):
        if not isinstance(row, Mapping):
            raise ValueError(f"row {row_number}: silver_row_mapping_required")
        if date_column not in row or measure_column not in row:
            raise ValueError(f"row {row_number}: selected_column_missing")
        day_value, amount = row[date_column], row[measure_column]
        if day_value is None or amount is None:
            raise ValueError(f"row {row_number}: selected_value_null")
        day = _iso_day(day_value, row_number)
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
