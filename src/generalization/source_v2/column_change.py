"""Compare explicitly supplied per-table metadata before local synthetic capture."""
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class LocalCDCColumnChange:
    """A structured local notice, without row values or raw type metadata."""

    table: str
    status: Literal['columns_added', 'blocked_schema_change', 'column_metadata_unconfirmed']
    added: tuple[str, ...] = ()
    removed: tuple[str, ...] = ()
    type_changed: tuple[str, ...] = ()

    @property
    def capture_state(self) -> Literal['paused_schema_change'] | None:
        # Expose the local transition separately from the existing refusal reason.
        # Additions and unconfirmed metadata do not establish a pause.
        return 'paused_schema_change' if self.status == 'blocked_schema_change' else None


@dataclass(frozen=True)
class SyntheticCDCColumnCheck:
    """Caller-supplied column-name/type snapshots for one synthetic table."""

    table: str
    previous: Mapping[str, str] | None
    current: Mapping[str, str] | None
    report: Callable[[LocalCDCColumnChange], None]


def _checked_columns(columns: Mapping[str, str] | None) -> dict[str, str] | None:
    # Missing or malformed evidence does not attest to an unchanged schema.
    if not isinstance(columns, Mapping):
        return None
    snapshot = dict(columns)
    if not snapshot or not all(
        type(name) is str and name.strip() and type(kind) is str and kind.strip()
        for name, kind in snapshot.items()
    ):
        return None
    return snapshot


def check_column_change(table: str, required: tuple[str, ...], check: SyntheticCDCColumnCheck) -> None:
    """Report additive changes and reject unconfirmed or incompatible snapshots."""
    previous = _checked_columns(check.previous)
    current = _checked_columns(check.current)
    if (check.table != table or previous is None or current is None
            or not all(column in previous for column in required)):
        check.report(LocalCDCColumnChange(table, 'column_metadata_unconfirmed'))
        raise ValueError('column_metadata_unconfirmed')
    added = tuple(sorted(current.keys() - previous.keys()))
    removed = tuple(sorted(previous.keys() - current.keys()))
    changed = tuple(sorted(
        name for name in previous.keys() & current.keys() if previous[name] != current[name]
    ))
    if removed or changed:
        # Treat an old-name disappearance as blocking; a new name does not prove a rename pairing.
        check.report(LocalCDCColumnChange(table, 'blocked_schema_change', added, removed, changed))
        raise ValueError('blocked_schema_change')
    if added:
        check.report(LocalCDCColumnChange(table, 'columns_added', added=added))
