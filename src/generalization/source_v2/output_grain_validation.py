"""Validate §18.6.5 grain uniqueness on local mart result rows."""

from collections.abc import Callable, Hashable, Iterable, Mapping, Sequence
from typing import TypeVar, cast

from .mart_candidate_gate import FailedMartCandidate, gate_candidate_grain


_OutputKeys = tuple[tuple[Hashable, ...], ...]
_T = TypeVar("_T")


def _declared_columns(columns: Sequence[str], parameter: str) -> tuple[str, ...]:
    if not isinstance(columns, Sequence) or isinstance(columns, (str, bytes, bytearray)):
        raise ValueError(f"{parameter} must be an ordered sequence of column names")
    declared = tuple(columns)
    if any(not isinstance(column, str) or not column.strip() for column in declared):
        raise ValueError(f"{parameter} must contain only nonblank column names")
    return declared


def validate_output_grain(
    rows: Iterable[Mapping[str, object]],
    *,
    grain_columns: Sequence[str],
    dimension_columns: Sequence[str],
    on_unique: Callable[[_OutputKeys], _T],
) -> FailedMartCandidate | _T:
    """Pass one composite key per row to the gate in grain-then-dimension order.

    The selected values must be hashable. A present None stays None.
    A malformed declaration or a missing key column raises ValueError before the gate.
    """
    grains = _declared_columns(grain_columns, "grain_columns")
    if not grains:
        raise ValueError("grain_columns must contain at least one column")
    columns = grains + _declared_columns(dimension_columns, "dimension_columns")
    if len(set(columns)) != len(columns):
        raise ValueError("grain_columns and dimension_columns must declare each column once")

    keys = []
    for row_number, row in enumerate(rows, start=1):
        key = []
        for column in columns:
            # Check presence before lookup so a mapping default cannot supply a missing value.
            if column not in row:
                raise ValueError(f"row {row_number} is missing declared key column {column!r}")
            # Preserve the value exactly. The gate requires hashable keys when building its set.
            key.append(cast(Hashable, row[column]))
        keys.append(tuple(key))
    return gate_candidate_grain(tuple(keys), on_unique=on_unique)
