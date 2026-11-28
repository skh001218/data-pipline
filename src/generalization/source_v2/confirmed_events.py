"""Bind validated v2 YAML to confirmed synthetic rows without executing a source."""

import yaml

from ..cdc_offline import LocalCDCSession
from ..paid_event_extraction import TableEvent, project_table_events, validate_table_event_declaration
from .validator import assess_safety
from .yaml_loader import _load


def _table_declaration(raw: bytes, table: str) -> tuple[str, dict]:
    """Validate the complete declaration without resolving source credentials."""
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

    # Select only literal fields from the validated mapping; connection and secret_ref are never forwarded.
    declaration = config['tables'].get(table) if type(table) is str else None
    if declaration is None:
        raise ValueError('table_event_declaration_unconfirmed')
    return config['source_id'], declaration


def _dropped_columns(declaration: dict) -> set[str]:
    # A join normalizer name does not specify the hash contract for derived data.
    rules = declaration.get('pii', {})
    if 'hash' in rules.values():
        raise ValueError('pii_hash_contract_unconfirmed')
    return {column for column, rule in rules.items() if rule == 'drop'}


def _project_rows(session: LocalCDCSession, table: str, dropped: set[str]) -> tuple[dict[str, object], ...]:
    # The CDC envelope key is internal and may duplicate a protected business value.
    excluded = dropped | {'key'}
    return tuple({column: value for column, value in row.items() if column not in excluded}
                 for row in session.rows(table))


def confirmed_table_rows_from_yaml(session: LocalCDCSession, raw: bytes, *, table: str) -> tuple[dict[str, object], ...]:
    """Project detached confirmed CDC rows without rewriting their source or position."""
    _, declaration = _table_declaration(raw, table)
    dropped = _dropped_columns(declaration)
    if declaration['capture'] != 'cdc':
        raise ValueError('table_row_declaration_unconfirmed')
    return _project_rows(session, table, dropped)


def confirmed_table_events_from_yaml(session: LocalCDCSession, raw: bytes, *, table: str) -> tuple[TableEvent, ...]:
    """Extract declared events only when their identity and timestamp inputs may be exposed."""
    source_id, declaration = _table_declaration(raw, table)
    dropped = _dropped_columns(declaration)
    key, events_from = declaration.get('key'), declaration.get('events_from')
    # Composite keys and undeclared events may be schema-valid but are outside this local path.
    if type(key) is not str or not isinstance(events_from, dict):
        raise ValueError('table_event_declaration_unconfirmed')
    columns = validate_table_event_declaration(source_id, table, key=key, events_from=events_from)
    if not dropped:
        return session.table_events(source_id, table, key=key, events_from=events_from)
    # Do not manufacture a replacement ID or timestamp from a removed field or the envelope.
    required = {key, 'data_origin', *(column for _, column in columns)}
    if (dropped | {'key'}) & required:
        raise ValueError('pii_event_dependency_unavailable')
    return project_table_events(source_id, table, key=key, events_from=events_from,
                                rows=_project_rows(session, table, dropped))
