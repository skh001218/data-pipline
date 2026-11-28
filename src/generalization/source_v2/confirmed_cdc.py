"""Gate synthetic local CDC replay with the existing validated source contract."""
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace

from ..cdc_offline import LocalCaptureConfirmation, LocalCDCSession, LocalRetainedWALWarning
from ..local_projection_binding import CDCProjectionBinding
from ..synthetic_replay_cdc import capture_replay_batch
from ..synthetic_source_replay import SyntheticReplay, _CUSTOMER_TABLE, replay_cdc_declaration
# Preserve the CDC module's existing import paths for metadata and notice types.
from .column_change import LocalCDCColumnChange as LocalCDCColumnChange
from .column_change import SyntheticCDCColumnCheck as SyntheticCDCColumnCheck
from .column_change import check_column_change
from .confirmed_privacy import validated_projection_config


@dataclass(frozen=True)
class LocalCDCNoChangesReport:
    """Synthetic byte observations at the unchanged position, not a batch receipt."""

    table: str
    position: int
    slot_lag_bytes: int | None
    retained_wal_bytes: int | None
    retained_wal_warning: LocalRetainedWALWarning | None


def capture_replay_batch_from_yaml(
    session: LocalCDCSession, raw: bytes, *, table: str, plan: SyntheticReplay,
    checkpoint: dict[str, object] | None = None, limit: int | None = None,
    customer_commit_us: Mapping[int, int] | None = None,
    column_check: SyntheticCDCColumnCheck | None = None,
    slot_lag_bytes: int | None = None, retained_wal_bytes: int | None = None,
    retained_wal_threshold_bytes: int | None = None,
    report_no_changes: Callable[[LocalCDCNoChangesReport], None] | None = None,
) -> tuple[LocalCaptureConfirmation, dict[str, object]] | None:
    """Validate the declaration, sink, and supplied column evidence before replay.

    Legacy offline examples may omit the column check; omission is not a schema verdict.
    On replay exhaustion, the optional local reporter runs once and the return stays None.
    """
    config = validated_projection_config(raw)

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
        check_column_change(table, (declaration['key'],), column_check)
    # Validate caller-supplied synthetic observations before any replay or write.
    if any(value is not None and (type(value) is not int or value < 0)
           for value in (slot_lag_bytes, retained_wal_bytes, retained_wal_threshold_bytes)):
        raise ValueError('invalid_cdc_slot_measurement')
    warning = None
    if (retained_wal_bytes is not None and retained_wal_threshold_bytes is not None
            and retained_wal_bytes > retained_wal_threshold_bytes):
        warning = LocalRetainedWALWarning(retained_wal_bytes, retained_wal_threshold_bytes)
    # Pass only validated source/table policy into the existing atomic replay confirmation.
    binding = CDCProjectionBinding(config['source_id'], table, tuple(sorted(declaration.get('pii', {}).items())))
    result = capture_replay_batch(session, plan, checkpoint=checkpoint, limit=limit,
                                  customer_commit_us=customer_commit_us, _binding=binding)
    if result is None:
        # Reuse the validated observations without fabricating a storage confirmation.
        if report_no_changes is not None:
            report_no_changes(LocalCDCNoChangesReport(
                table, session.checkpoint, slot_lag_bytes, retained_wal_bytes, warning,
            ))
        return None
    confirmation, token = result
    # Enrich the returned local confirmation without changing raw storage or the replay token.
    return replace(confirmation, slot_lag_bytes=slot_lag_bytes, retained_wal_bytes=retained_wal_bytes,
                   retained_wal_warning=warning), token
