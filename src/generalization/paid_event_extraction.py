"""Project N-05 events from declared fields in confirmed synthetic rows."""
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
import re
from typing import TypeVar


_SEGMENT = re.compile(r'[A-Za-z0-9_.-]+')
_UTC = re.compile(r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:Z|\+00:00)')


# Only the order event mappings declared by the §18.5 example are supported here.
_ORDER_EVENT_COLUMNS = {
    'order_created': 'created_at',
    'order_paid': 'paid_at',
    'order_cancelled': 'cancelled_at',
}


@dataclass(frozen=True)
class TableEvent:
    event_id: str
    event_ts_utc: datetime
    action: str
    data_origin: str


@dataclass(frozen=True)
class OrderEvent(TableEvent):
    """The existing order projection result type."""


_Event = TypeVar('_Event', bound=TableEvent)


@dataclass(frozen=True)
class PaidEvent:
    event_id: str
    event_ts_utc: datetime
    action: str = 'order_paid'
    data_origin: str = 'synthetic'


def _segment(value: object) -> bool:
    # Keep colon-delimited identity unambiguous without inventing a real-key encoding.
    return type(value) is str and _SEGMENT.fullmatch(value) is not None


def parse_synthetic_paid_time(paid_at: object) -> datetime:
    """Parse only explicit UTC instants representable at microsecond precision."""
    if not isinstance(paid_at, str) or not _UTC.fullmatch(paid_at):
        raise ValueError('synthetic_paid_time_must_be_utc')
    try:
        return datetime.fromisoformat(paid_at)
    except ValueError:
        raise ValueError('synthetic_paid_time_must_be_utc') from None


def project_paid_events(source_id: str, events_from: Mapping[str, str],
                        rows: Iterable[Mapping[str, object]]) -> tuple[PaidEvent, ...]:
    """Keep the paid-only output type, validation and acceptance of a wider declaration."""
    if not isinstance(events_from, Mapping) or events_from.get('order_paid') != 'paid_at':
        raise ValueError('order_paid_declaration_unconfirmed')
    return tuple(PaidEvent(event.event_id, event.event_ts_utc, data_origin=event.data_origin)
                 for event in _project_events(source_id, 'orders', 'key', (('order_paid', 'paid_at'),),
                                              rows, OrderEvent, legacy_paid=True))


def project_order_events(source_id: str, events_from: Mapping[str, str],
                         rows: Iterable[Mapping[str, object]]) -> tuple[OrderEvent, ...]:
    """Project only the declared, supported timestamps from confirmed orders."""
    if not isinstance(events_from, Mapping):
        raise ValueError('order_event_declaration_unconfirmed')
    columns = tuple(events_from.items())
    if not columns or any(action not in _ORDER_EVENT_COLUMNS or _ORDER_EVENT_COLUMNS[action] != column
                          for action, column in columns):
        raise ValueError('order_event_declaration_unconfirmed')
    return _project_events(source_id, 'orders', 'key', columns, rows, OrderEvent)


def validate_table_event_declaration(source_id: str, table: str, *, key: str,
                                     events_from: Mapping[str, str]) -> tuple[tuple[str, str], ...]:
    """Check the offline extractor's supported subset without touching rows."""
    if not _segment(table) or not _segment(key) or not isinstance(events_from, Mapping):
        raise ValueError('table_event_declaration_unconfirmed')
    columns = tuple(events_from.items())
    if not columns or any(not _segment(action) or not _segment(column) for action, column in columns):
        raise ValueError('table_event_declaration_unconfirmed')
    if not _segment(source_id):
        raise ValueError('invalid_synthetic_event_source')
    return columns


def project_table_events(source_id: str, table: str, *, key: str, events_from: Mapping[str, str],
                         rows: Iterable[Mapping[str, object]]) -> tuple[TableEvent, ...]:
    """Use only the literal field names in the validated declaration."""
    columns = validate_table_event_declaration(source_id, table, key=key, events_from=events_from)
    return _project_events(source_id, table, key, columns, rows, TableEvent)


def _project_events(source_id: str, table: str, key_column: str, columns: tuple[tuple[str, str], ...],
                    rows: Iterable[Mapping[str, object]], event_type: type[_Event], *,
                    legacy_paid: bool = False) -> tuple[_Event, ...]:
    # Validate confirmed provenance and identity once, before exposing any result rows.
    if not _segment(source_id):
        raise ValueError('invalid_synthetic_event_source')
    seen = set()
    events = []
    for row in rows:
        if not isinstance(row, Mapping):
            raise ValueError('synthetic_order_row_required')
        origin = row.get('data_origin')
        if not isinstance(origin, str) or origin not in ('synthetic', 'replay', 'simulated_change'):
            raise ValueError('synthetic_order_row_required')
        # A declared identity column is never inferred from the synthetic CDC envelope.
        if event_type is TableEvent and key_column not in row:
            raise ValueError('table_event_key_missing')
        key = row.get(key_column)
        if not isinstance(key, str) or not _segment(key) or key in seen:
            raise ValueError('invalid_synthetic_table_event_key' if event_type is TableEvent
                             else 'invalid_synthetic_order_key')
        seen.add(key)
        for action, column in columns:
            # A missing declared field is invalid; explicit NULL is not an event.
            if column not in row:
                raise ValueError('paid_event_time_missing' if legacy_paid else
                                 'table_event_time_missing' if event_type is TableEvent else 'order_event_time_missing')
            value = row[column]
            if value is None:
                continue
            try:
                timestamp = parse_synthetic_paid_time(value)
            except ValueError:
                if legacy_paid:
                    raise
                raise ValueError('synthetic_table_event_time_must_be_utc' if event_type is TableEvent
                                 else 'synthetic_order_event_time_must_be_utc') from None
            events.append(event_type(f'{source_id}:{table}:{key}:{action}', timestamp, action, origin))
    return tuple(sorted(events, key=lambda event: event.event_id))
