"""Connect the fixed synthetic source replay to the existing local CDC session."""
from .cdc_offline import LocalCaptureConfirmation, LocalCDCSession
from .synthetic_source_replay import SyntheticReplay, replay_after


def capture_replay_batch(
    session: LocalCDCSession,
    plan: SyntheticReplay,
    *,
    checkpoint: dict[str, object] | None = None,
    limit: int | None = None,
) -> tuple[LocalCaptureConfirmation, dict[str, object]] | None:
    """Confirm a single batch for a dedicated empty-at-zero synthetic replay session.

    If the token is omitted, reconstruct it from confirmed local history.
    An exhausted replay is a no-op, not an empty file commit.
    """
    if limit is not None and (type(limit) is not int or limit < 1):
        raise ValueError("invalid_replay_cdc_batch_limit")
    # Both supplied and reconstructed tokens go through the producer's plan check.
    if checkpoint is None:
        checkpoint = session.confirmed_replay_checkpoint()
    offered = replay_after(plan, checkpoint)
    prior = 0 if checkpoint is None else checkpoint["seq"]
    if (session.checkpoint != prior or session.applied_count != prior
            or (prior == 0 and session.rows(plan.table))):
        raise ValueError("replay_cdc_position_mismatch")
    # The producer already attested the token; require the sink to attest the same plan.
    plan_token = checkpoint if checkpoint is not None else offered[0]["checkpoint"]
    plan_hash = plan_token["schedule_sha256"]
    if not isinstance(plan_hash, str):
        raise ValueError("replay_checkpoint_mismatch")
    session.require_replay_plan(plan_hash)
    batch = offered[:limit]
    if not batch:
        return None

    # Use the producer's sequence, never its scheduling clock or any inferred commit time.
    events = []
    for change in batch:
        origin = change["data_origin"]
        if change["synthetic_only"] is not True or origin not in ("replay", "simulated_change"):
            raise ValueError("synthetic_replay_change_required")
        key, op = change["key"], change["op"]
        # Orders already carry a complete after-image. Keep the legacy scalar adapter separate.
        if plan.table == "orders":
            after = change["after"]
        else:
            after = None if op == "DELETE" else {"key": key, "value": change["value"], "data_origin": origin}
        events.append({"lsn": change["seq"], "table": plan.table, "key": key,
                       "op": op, "after": after, "data_origin": origin})
    confirmation = session.capture_local(events, replay_plan_sha256=plan_hash)
    return confirmation, batch[-1]["checkpoint"]
