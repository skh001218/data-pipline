"""Gate synthetic local CDC replay with the existing validated source contract."""
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Literal

import yaml

from ..cdc_offline import LocalCaptureConfirmation, LocalCDCSession
from ..synthetic_replay_cdc import capture_replay_batch
from ..synthetic_source_replay import SyntheticReplay, _CUSTOMER_TABLE, replay_cdc_declaration
from .validator import assess_safety
from .yaml_loader import _load


@dataclass(frozen=True)
class LocalCDCColumnChange:
    """A structured local notice, without row values or raw type metadata."""

    table: str
    status: Literal['columns_added', 'blocked_schema_change', 'column_metadata_unconfirmed']
    added: tuple[str, ...] = ()
    removed: tuple[str, ...] = ()
    type_changed: tuple[str, ...] = ()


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


def _check_column_change(table: str, key: str, check: SyntheticCDCColumnCheck) -> None:
    previous = _checked_columns(check.previous)
    current = _checked_columns(check.current)
    if check.table != table or previous is None or current is None or key not in previous:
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


def capture_replay_batch_from_yaml(
    session: LocalCDCSession, raw: bytes, *, table: str, plan: SyntheticReplay,
    checkpoint: dict[str, object] | None = None, limit: int | None = None,
    customer_commit_us: Mapping[int, int] | None = None,
    column_check: SyntheticCDCColumnCheck | None = None,
) -> tuple[LocalCaptureConfirmation, dict[str, object]] | None:
    """Validate the declaration, sink, and supplied column evidence before replay.

    Legacy offline examples may omit the column check; omission is not a schema verdict.
    """
    try:
        config = _load(raw)
    except (yaml.YAMLError, UnicodeError, ValueError, RecursionError):
        raise ValueError('source_yaml_invalid') from None
    try:
        report = assess_safety(config)
    except (TypeError, ValueError, RecursionError):
        raise ValueError('source_configuration_invalid') from None
    if not report['configuration_valid'] or report['errors']:
        raise ValueError('source_configuration_invalid')

    declaration = config['tables'].get(table) if type(table) is str else None
    # Use only validated declarations; connection fields are never passed to the local collector.
    if (declaration is None or declaration.get('capture') != 'cdc'
            or (table, declaration.get('role'), declaration.get('key')) != replay_cdc_declaration(plan)):
        raise ValueError('replay_cdc_declaration_mismatch')
    # The dedicated customer plan is defined for the canonical SCD2 history only.
    if table == _CUSTOMER_TABLE and declaration.get('history') != 'scd2':
        raise ValueError('replay_cdc_declaration_mismatch')
    session.require_replay_target(table)
    if column_check is not None:
        _check_column_change(table, declaration['key'], column_check)
    return capture_replay_batch(session, plan, checkpoint=checkpoint, limit=limit,
                                customer_commit_us=customer_commit_us)
