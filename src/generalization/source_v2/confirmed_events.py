"""Bind validated v2 YAML to confirmed synthetic rows without executing a source."""

from pathlib import Path

from ..cdc_offline import LocalCDCSession
from ..local_projection_binding import CDCProjectionBinding
from ..paid_event_extraction import TableEvent, project_table_events, validate_table_event_declaration
from .confirmed_privacy import projection_dropped_columns, validated_projection_config


def _table_declaration(raw: bytes, table: str) -> tuple[str, dict]:
    """Validate the complete declaration without resolving source credentials."""
    config = validated_projection_config(raw)

    # Select only literal fields from the validated mapping; connection and secret_ref are never forwarded.
    declaration = config['tables'].get(table) if type(table) is str else None
    if declaration is None:
        raise ValueError('table_event_declaration_unconfirmed')
    return config['source_id'], declaration


def _project_rows(session: LocalCDCSession, table: str, dropped: set[str]) -> tuple[dict[str, object], ...]:
    # The CDC envelope key is internal and may duplicate a protected business value.
    excluded = dropped | {'key'}
    return tuple({column: value for column, value in row.items() if column not in excluded}
                 for row in session.rows(table))


def _reopen_for_projection(root: Path, source_id: str, table: str, declaration: dict) -> LocalCDCSession:
    # A preopened session cannot prove the policy was checked before raw I/O.
    if not isinstance(root, Path):
        raise ValueError('cdc_projection_root_required')
    binding = CDCProjectionBinding(source_id, table, tuple(sorted(declaration.get('pii', {}).items())))
    return LocalCDCSession.reopen(root, projection=binding)


def confirmed_table_rows_from_yaml(root: Path, raw: bytes, *, table: str) -> tuple[dict[str, object], ...]:
    """Project rows only after the selected checkpoint attests the source and policy."""
    source_id, declaration = _table_declaration(raw, table)
    dropped = projection_dropped_columns(declaration)
    if declaration['capture'] != 'cdc':
        raise ValueError('table_row_declaration_unconfirmed')
    return _project_rows(_reopen_for_projection(root, source_id, table, declaration), table, dropped)


def confirmed_table_events_from_yaml(root: Path, raw: bytes, *, table: str) -> tuple[TableEvent, ...]:
    """Extract declared events only when their identity and timestamp inputs may be exposed."""
    source_id, declaration = _table_declaration(raw, table)
    dropped = projection_dropped_columns(declaration)
    key, events_from = declaration.get('key'), declaration.get('events_from')
    # Composite keys and undeclared events may be schema-valid but are outside this local path.
    if declaration['capture'] != 'cdc' or type(key) is not str or not isinstance(events_from, dict):
        raise ValueError('table_event_declaration_unconfirmed')
    columns = validate_table_event_declaration(source_id, table, key=key, events_from=events_from)
    # Do not manufacture a replacement ID or timestamp from a removed field or the envelope.
    required = {key, 'data_origin', *(column for _, column in columns)}
    if (dropped | {'key'}) & required:
        raise ValueError('pii_event_dependency_unavailable')
    session = _reopen_for_projection(root, source_id, table, declaration)
    return project_table_events(source_id, table, key=key, events_from=events_from,
                                rows=_project_rows(session, table, dropped))
