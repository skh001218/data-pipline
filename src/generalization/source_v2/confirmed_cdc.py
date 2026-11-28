"""Gate synthetic local CDC replay with the existing validated source contract."""
from collections.abc import Mapping

import yaml

from ..cdc_offline import LocalCaptureConfirmation, LocalCDCSession
from ..synthetic_replay_cdc import capture_replay_batch
from ..synthetic_source_replay import SyntheticReplay, _CUSTOMER_TABLE, replay_cdc_declaration
# Preserve the CDC module's existing import paths for metadata and notice types.
from .column_change import LocalCDCColumnChange as LocalCDCColumnChange
from .column_change import SyntheticCDCColumnCheck as SyntheticCDCColumnCheck
from .column_change import check_column_change
from .validator import assess_safety
from .yaml_loader import _load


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
        check_column_change(table, (declaration['key'],), column_check)
    return capture_replay_batch(session, plan, checkpoint=checkpoint, limit=limit,
                                customer_commit_us=customer_commit_us)
