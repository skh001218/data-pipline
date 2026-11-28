"""Connect the fixed synthetic source replay to the existing local CDC session."""
from .cdc_offline import LocalCaptureConfirmation, LocalCDCSession
from .synthetic_source_replay import SyntheticReplay, replay_after


_TABLE = "fixture_state"


def capture_replay_batch(
    session: LocalCDCSession,
    plan: SyntheticReplay,
    *,
    checkpoint: dict[str, object] | None = None,
    limit: int | None = None,
) -> tuple[LocalCaptureConfirmation, dict[str, object]] | None:
    """Confirm a single batch for a dedicated empty-at-zero synthetic replay session.

    On resume, pass the previously returned producer token with the restored
    session. An exhausted replay is a no-op, not an empty file commit.
    """
    if limit is not None and (type(limit) is not int or limit < 1):
        raise ValueError("invalid_replay_cdc_batch_limit")
    offered = replay_after(plan, checkpoint)
    prior = 0 if checkpoint is None else checkpoint["seq"]
    if (session.checkpoint != prior or session.applied_count != prior
            or (prior == 0 and session.rows(_TABLE))):
        raise ValueError("replay_cdc_position_mismatch")
    batch = offered[:limit]
    if not batch:
        return None

    # Use the producer's sequence, never its scheduling clock or any inferred commit time.
    events = []
    for change in batch:
        if change["synthetic_only"] is not True or change["data_origin"] not in ("replay", "simulated_change"):
            raise ValueError("synthetic_replay_change_required")
        key, op = change["key"], change["op"]
        after = None if op == "DELETE" else {
            "key": key, "value": change["value"], "data_origin": "synthetic",
        }
        events.append({"lsn": change["seq"], "table": _TABLE, "key": key,
                       "op": op, "after": after, "data_origin": "synthetic"})
    confirmation = session.capture_local(events)
    return confirmation, batch[-1]["checkpoint"]
