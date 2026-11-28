"""Bind validated v2 YAML to confirmed synthetic rows without executing a source."""

import yaml

from ..cdc_offline import LocalCDCSession
from ..paid_event_extraction import TableEvent, validate_table_event_declaration
from .validator import assess_safety
from .yaml_loader import _load


def confirmed_table_events_from_yaml(session: LocalCDCSession, raw: bytes, *, table: str) -> tuple[TableEvent, ...]:
    """Extract one declared table's events offline; configuration is not execution authorization."""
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
    source_id, key, events_from = config['source_id'], declaration.get('key'), declaration.get('events_from')
    # Composite keys and undeclared events may be schema-valid but are outside this local path.
    validate_table_event_declaration(source_id, table, key=key, events_from=events_from)
    return session.table_events(source_id, table, key=key, events_from=events_from)
