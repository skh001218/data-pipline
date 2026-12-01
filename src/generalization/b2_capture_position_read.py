"""Read the current incremental and CDC checkpoints through their existing ctl tables."""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal

from psycopg import Connection
from psycopg.rows import tuple_row


@dataclass(frozen=True)
class CapturePosition:
    source_id: str
    source_table: str
    binding_id: str
    checkpoint_generation: str
    last_success_at: datetime


@dataclass(frozen=True)
class IncrementalPosition(CapturePosition):
    capture_method: Literal["incremental"] = field(init=False, default="incremental")
    watermark: datetime | None
    overlap_seconds: int


@dataclass(frozen=True)
class CdcPosition(CapturePosition):
    capture_method: Literal["cdc"] = field(init=False, default="cdc")
    confirmed_lsn: str


_INCREMENTAL = """
    SELECT s.source_id, s.source_table, p.binding_id, p.generation, r.committed_at,
           r.watermark, r.overlap_seconds
    FROM ctl.source_registry s
    JOIN ctl.capture_position p USING (binding_id)
    JOIN ctl.capture_run r USING (binding_id, generation)
    WHERE s.source_id = %s AND s.source_table = %s AND s.capture_method = 'incremental'
"""

_CDC = """
    SELECT p.source_id, p.source_table, p.binding_id, p.generation, r.committed_at,
           r.confirmed_lsn::text
    FROM ctl.cdc_capture_position p
    JOIN ctl.cdc_capture_run r USING (binding_id, generation)
    WHERE p.source_id = %s AND p.source_table = %s
"""


def read_capture_positions(
    source_id: str,
    source_table: str,
    *,
    incremental: Connection | None = None,
    cdc: Connection | None = None,
) -> tuple[IncrementalPosition | CdcPosition, ...]:
    """Return one row per supplied capture method with a current position.

    Supply each method's authorized connection. The caller owns its transaction
    and snapshot. A combined call reads each method independently, in incremental
    then CDC order. The CDC LSN describes the durable ctl checkpoint and can lead
    the slot's live flush position while ACK is pending.
    """
    if incremental is None and cdc is None:
        raise ValueError("Supply an incremental or CDC ctl connection")

    positions = []
    for connection, query, position_type in (
        (incremental, _INCREMENTAL, IncrementalPosition),
        (cdc, _CDC, CdcPosition),
    ):
        if connection is None:
            continue
        with connection.cursor(row_factory=tuple_row) as cursor:
            row = cursor.execute(query, (source_id, source_table)).fetchone()
        if row is not None:
            positions.append(position_type(*row))
    return tuple(positions)
