"""Read a table's last confirmed position from an existing synthetic local store."""
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from ..incremental_raw_confirmation import SyntheticIncrementalCapture
from .confirmed_events import _reopen_for_projection
from .confirmed_incremental import _store_binding
from .confirmed_privacy import validated_projection_config


@dataclass(frozen=True)
class LocalCapturePosition:
    """Expose position metadata only, with distinct incremental and synthetic CDC units."""

    source_id: str
    table: str
    capture: Literal['incremental', 'cdc']
    position: int
    position_unit: Literal['utc_epoch_microseconds', 'synthetic_cdc_position']


def last_confirmed_capture_position_from_yaml(root: Path, raw: bytes, *, table: str) -> LocalCapturePosition:
    """Verify the YAML binding and reopen the selected version without writing or projecting rows."""
    config = validated_projection_config(raw)
    declaration = config['tables'].get(table) if type(table) is str else None
    if declaration is None:
        raise ValueError('local_capture_position_declaration_unconfirmed')
    source_id = config['source_id']
    # The validated capture method selects the verifier; never try another store format on failure.
    method = declaration.get('capture')
    if method == 'cdc':
        session = _reopen_for_projection(root, source_id, table, declaration)
        return LocalCapturePosition(source_id, table, 'cdc', session.checkpoint, 'synthetic_cdc_position')
    if method == 'incremental' and declaration.get('role') == 'event_stream':
        key, clock = declaration.get('key'), declaration.get('time')
        if isinstance(key, str) and isinstance(clock, str) and key.strip() and clock.strip():
            binding = _store_binding(config, table, key, clock)
            capture = SyntheticIncrementalCapture.reopen(root, projection=binding)
            return LocalCapturePosition(source_id, table, 'incremental', capture.watermark_us,
                                        'utc_epoch_microseconds')
    raise ValueError('local_capture_position_declaration_unconfirmed')
