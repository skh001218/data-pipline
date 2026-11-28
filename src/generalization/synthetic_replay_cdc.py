"""Connect the fixed synthetic source replay to the existing local CDC session."""
from collections.abc import Mapping

from .cdc_offline import LocalCaptureConfirmation, LocalCDCSession
from .local_projection_binding import CDCProjectionBinding
from .synthetic_replay_customer_history import _customer_tier_versions
from .synthetic_source_replay import SyntheticReplay, _CUSTOMER_KEY, _CUSTOMER_TABLE, replay_after


def capture_replay_batch(
    session: LocalCDCSession,
    plan: SyntheticReplay,
    *,
    checkpoint: dict[str, object] | None = None,
    limit: int | None = None,
    customer_commit_us: Mapping[int, int] | None = None,
    _binding: CDCProjectionBinding | None = None,
) -> tuple[LocalCaptureConfirmation, dict[str, object]] | None:
    """Confirm a single batch for a dedicated empty-at-zero synthetic replay session.

    If the token is omitted, reconstruct it from confirmed local history.
    An exhausted replay is a no-op, not an empty file commit.
    Explicit customer commit times are keyed by this batch's replay positions.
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
        # Contract tables carry complete after-images; keep the legacy scalar adapter separate.
        if plan.table in ("orders", _CUSTOMER_TABLE):
            after = change["after"]
        else:
            after = None if op == "DELETE" else {"key": key, "value": change["value"], "data_origin": origin}
        events.append({"lsn": change["seq"], "table": plan.table, "key": key,
                       "op": op, "after": after, "data_origin": origin})
    # Commit-time evidence is part of the validated envelope, not the replay clock or a sidecar.
    customer_table = _CUSTOMER_TABLE if plan.table == _CUSTOMER_TABLE else "fixture_state"
    customer = [event for event in events if event["table"] == customer_table and event["key"] == _CUSTOMER_KEY]
    if customer_commit_us is not None or customer:
        prior_customer = session.confirmed_changes(customer_table, _CUSTOMER_KEY)
        # The dedicated SCD2 fixture requires explicit commit times from its first batch.
        clocked = customer_table == _CUSTOMER_TABLE or any("commit_us" in event for event in prior_customer)
        if customer_commit_us is not None or clocked:
            supplied = dict(customer_commit_us) if customer_commit_us is not None else {}
            if any(type(seq) is not int for seq in supplied) or supplied.keys() != {event["lsn"] for event in customer}:
                raise ValueError("commit_time_unconfirmed")
            for event in customer:
                event["commit_us"] = supplied[event["lsn"]]
            _customer_tier_versions((*prior_customer, *customer), table=customer_table)
    # Source policy travels with this batch, not with the caller-managed replay token.
    confirmation = session.capture_local(events, replay_plan_sha256=plan_hash, _binding=_binding)
    return confirmation, batch[-1]["checkpoint"]
