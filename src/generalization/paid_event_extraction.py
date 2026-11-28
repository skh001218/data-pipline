"""Project the N-05 paid event from one confirmed synthetic orders snapshot."""
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
import re


_SEGMENT = re.compile(r'[A-Za-z0-9_.-]+')
_UTC = re.compile(r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:Z|\+00:00)')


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
    """Return the current paid-event projection; the caller supplies confirmed CDC rows.

    This intentionally rebuilds the bounded synthetic projection. A revised time
    leaves its event ID intact; a deleted row is absent. No sink, physical source
    mapping, CDC acknowledgement or published deletion is performed here.
    """
    if not isinstance(events_from, Mapping) or events_from.get('order_paid') != 'paid_at':
        raise ValueError('order_paid_declaration_unconfirmed')
    if not _segment(source_id):
        raise ValueError('invalid_synthetic_event_source')
    seen = set()
    events = []
    for row in rows:
        if not isinstance(row, Mapping):
            raise ValueError('synthetic_order_row_required')
        # Carry only supported synthetic provenance from the confirmed after-image.
        origin = row.get('data_origin')
        if not isinstance(origin, str) or origin not in ('synthetic', 'replay', 'simulated_change'):
            raise ValueError('synthetic_order_row_required')
        key = row.get('key')
        if not isinstance(key, str) or not _segment(key) or key in seen:
            raise ValueError('invalid_synthetic_order_key')
        seen.add(key)
        if 'paid_at' not in row:
            raise ValueError('paid_event_time_missing')
        paid_at = row['paid_at']
        if paid_at is None:
            continue
        timestamp = parse_synthetic_paid_time(paid_at)
        events.append(PaidEvent(f'{source_id}:orders:{key}:order_paid', timestamp, data_origin=origin))
    return tuple(sorted(events, key=lambda event: event.event_id))
