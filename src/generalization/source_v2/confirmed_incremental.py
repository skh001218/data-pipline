"""Use validated source-v2 overlap settings for an isolated synthetic capture."""
from collections.abc import Callable, Iterable, Mapping
from datetime import date
from pathlib import Path

from ..incremental_overlap import EventRow, KeyComparison
from ..incremental_raw_confirmation import (
    IncrementalStoreBinding, LocalDayKeyAudit, LocalIncrementalRunReport, SyntheticIncrementalCapture,
)
from .column_change import SyntheticCDCColumnCheck, check_column_change
from .confirmed_privacy import projection_dropped_columns, validated_projection_config


def _event_rows(
    visible: Iterable[Mapping[str, object]], key: str, time: str, *, preserve_replay_value: bool = False,
) -> Iterable[EventRow]:
    # Read the declared source clock in integer UTC microseconds, never a delivery deadline.
    for row in visible:
        if not isinstance(row, Mapping):
            raise ValueError('invalid_incremental_event')
        identity, timestamp, origin = row.get(key), row.get(time), row.get('data_origin')
        if not isinstance(identity, str) or type(timestamp) is not int or not isinstance(origin, str):
            raise ValueError('invalid_incremental_event')
        # Historical replay uses the same literal `value` field as EventRow.from_replay.
        # An absent value stays None; present strings (including empty) are not inferred from the key.
        value = row.get('value') if preserve_replay_value and origin == 'replay' else None
        if value is not None and not isinstance(value, str):
            raise ValueError('invalid_incremental_event')
        yield EventRow(identity, timestamp, value=value, data_origin=origin)


def _incremental_settings(raw: bytes, table: str) -> tuple[IncrementalStoreBinding, int]:
    """Validate the selected declaration before either local ingestion path is called."""
    config = validated_projection_config(raw)
    settings = config['tables'].get(table) if type(table) is str else None
    if settings is None or settings.get('role') != 'event_stream' or settings.get('capture') != 'incremental':
        raise ValueError('incremental_declaration_unconfirmed')
    key, time, overlap = settings.get('key'), settings.get('time'), settings.get('overlap_minutes')
    # The schema admits numeric overlap; the existing local collector supports positive whole minutes only.
    if (not isinstance(key, str) or not key.strip() or not isinstance(time, str) or not time.strip()
            or type(overlap) is not int or overlap <= 0):
        raise ValueError('incremental_declaration_unconfirmed')
    return _store_binding(config, table, key, time), overlap


def _store_binding(config: dict, table: str, key: str, time: str) -> IncrementalStoreBinding:
    # Derive provenance from validated declarations only, not paths or input rows.
    pii = config['tables'][table].get('pii', {})
    return IncrementalStoreBinding(config['source_id'], table, key, time, tuple(sorted(pii.items())))


def confirm_incremental_from_yaml(
    capture: SyntheticIncrementalCapture, raw: bytes, *, table: str,
    visible: Iterable[Mapping[str, object]], cut_us: int,
    column_check: SyntheticCDCColumnCheck | None = None,
    report: Callable[[LocalIncrementalRunReport], None] | None = None,
) -> tuple[str, str]:
    """Confirm a synthetic snapshot, checking caller-supplied column evidence when present."""
    binding, overlap = _incremental_settings(raw, table)
    key, time = binding.key, binding.time
    # Check the declared key and event-time metadata before the collector can consume rows.
    if column_check is not None:
        check_column_change(table, (key, time), column_check)
    return capture.confirm(_event_rows(visible, key, time), cut_us=cut_us, overlap_minutes=overlap,
                           _binding=binding, report=report)


def audit_and_recover_incremental_day_from_yaml(
    capture: SyntheticIncrementalCapture, raw: bytes, *, table: str,
    day: date, source_keys: Iterable[str] | None,
    notify: Callable[[LocalDayKeyAudit], None],
    reread_day: Callable[[date], Iterable[Mapping[str, object]]],
) -> tuple[KeyComparison, tuple[str, str] | None]:
    """Recover one UTC day using caller-supplied historical rows and the declared fields."""
    # Validate before inventory consumption or callbacks; overlap applies only to forward capture.
    binding, _ = _incremental_settings(raw, table)

    def declared_rows(selected: date) -> Iterable[EventRow]:
        # Only the existing replay key/original-clock adapter has a confirmed value mapping.
        yield from _event_rows(reread_day(selected), binding.key, binding.time,
                               preserve_replay_value=(binding.key, binding.time) == ('key', 'original_us'))

    return capture.audit_and_recover_local_day(day, source_keys, notify=notify, reread_day=declared_rows, _binding=binding)


def confirm_replay_incremental_from_yaml(
    capture: SyntheticIncrementalCapture, raw: bytes, *, table: str,
    visible: Iterable[dict], cut_us: int,
    column_check: SyntheticCDCColumnCheck | None = None,
    report: Callable[[LocalIncrementalRunReport], None] | None = None,
) -> tuple[str, str]:
    """Collect replay INSERTs through the existing #210 original-clock converter."""
    binding, overlap = _incremental_settings(raw, table)
    key, time = binding.key, binding.time
    # The replay envelope exposes exactly these columns; do not alias a delivery clock.
    if (key, time) != ('key', 'original_us'):
        raise ValueError('incremental_replay_declaration_unconfirmed')
    if column_check is not None:
        check_column_change(table, (key, time), column_check)
    return capture.confirm_replay_inserts(visible, cut_us=cut_us, overlap_minutes=overlap,
                                         _binding=binding, report=report)


def confirmed_incremental_rows_from_yaml(
    root: Path, raw: bytes, *, table: str,
) -> tuple[dict[str, object], ...]:
    """Project only app_events with matching confirmed source and table evidence."""
    config = validated_projection_config(raw)
    declaration = config['tables'].get(table) if table == 'app_events' else None
    if declaration is None or (declaration.get('role'), declaration.get('capture')) != ('event_stream', 'incremental'):
        raise ValueError('incremental_declaration_unconfirmed')
    dropped = projection_dropped_columns(declaration)
    key, clock = declaration.get('key'), declaration.get('time')
    if not isinstance(key, str) or not isinstance(clock, str) or (key, clock) not in (
        ('event_id', 'created_at'), ('key', 'original_us'),
    ):
        raise ValueError('incremental_pii_mapping_unconfirmed')

    # Map only the known adapters' source aliases and the literal stored fields.
    aliases = {'key': 'key', 'event_us': 'event_us', 'value': 'value', 'data_origin': 'data_origin',
               key: 'key', clock: 'event_us'}
    if dropped - aliases.keys():
        raise ValueError('incremental_pii_mapping_unconfirmed')
    excluded = {aliases[column] for column in dropped}
    # Opaque payloads are not exposed. On replay the payload can duplicate the key,
    # so a value drop also withholds the key rather than relying on independent values.
    if 'value' in excluded:
        excluded.add('key')
    capture = SyntheticIncrementalCapture.reopen(root, projection=_store_binding(config, table, key, clock))
    return tuple({column: value for column, value in
                  (('key', row.key), ('event_us', row.event_us), ('data_origin', row.data_origin))
                  if column not in excluded} for row in capture.confirmed_rows())
