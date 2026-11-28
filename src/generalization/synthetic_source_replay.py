"""Generate the v19 P2 offline source schedule, never production events or DB writes."""
from dataclasses import dataclass
from hashlib import sha256
import json

from ingest.stream_replay import replay_event_us


# Only fictional keys and values: this is not a physical table contract, and a
# real Online Retail II credit invoice is never paired with a real order here.
_ROWS = (
    (0, "INSERT", "fixture-order", "paid", "replay"),
    (0, "INSERT", "fixture-customer", "fixture-tier-a", "replay"),
    (4, "UPDATE", "fixture-order", "cancelled", "simulated_change"),
    (6, "UPDATE", "fixture-customer", "fixture-tier-b", "simulated_change"),
    (8, "INSERT", "fixture-delete-target", "fixture-value", "simulated_change"),
    (10, "DELETE", "fixture-delete-target", None, "simulated_change"),
)


@dataclass(frozen=True)
class SyntheticReplay:
    """Fixed scenario input; no file paths, real-data fields, sink or wall clock."""

    T0_us: int
    num: int
    den: int


def _schedule(plan: SyntheticReplay) -> tuple[int, ...]:
    # Reuse Stage 5's integer speed/overflow rules with a synthetic time origin.
    return tuple(replay_event_us(T0_us=plan.T0_us, t0_us=0, original_us=row[0],
                                 num=plan.num, den=plan.den) for row in _ROWS)


def build_synthetic_replay(*, T0_us: int, num: int, den: int) -> SyntheticReplay:
    plan = SyntheticReplay(T0_us, num, den)
    _schedule(plan)  # Refuse invalid clocks even if the consumer never requests rows.
    return plan


def replay_after(plan: SyntheticReplay, checkpoint: dict[str, object] | None = None) -> tuple[dict, ...]:
    """Offer the strict suffix after a caller-confirmed sequence, without saving it.

    The caller must persist a row's checkpoint only after applying that row.
    This function proves deterministic resumption from that boundary, not atomic
    sink/checkpoint durability or exactly-once delivery on a live system.
    """
    due = _schedule(plan)
    # Bind the resume token to the ordered fixture and clock, not just a time or index.
    serial = json.dumps(["p2-synthetic-replay-v1", plan.T0_us, plan.num, plan.den, _ROWS],
                        separators=(",", ":"), allow_nan=False).encode("utf-8")
    digest = sha256(serial).hexdigest()
    position = 0
    if checkpoint is not None:
        if not isinstance(checkpoint, dict) or set(checkpoint) != {"schedule_sha256", "seq"}:
            raise ValueError("replay_checkpoint_mismatch")
        seq = checkpoint["seq"]
        if (checkpoint["schedule_sha256"] != digest or type(seq) is not int
                or not 1 <= seq <= len(_ROWS)):
            raise ValueError("replay_checkpoint_mismatch")
        position = seq

    # Keep the original fixture clock separate from the scheduled delivery clock.
    # Equal planned timestamps use fixture order (sequence), including on resume.
    return tuple({"synthetic_only": True, "seq": index, "due_us": due[index - 1],
                  "original_us": original_us,
                  "op": op, "key": key, "value": value, "data_origin": origin,
                  "checkpoint": {"schedule_sha256": digest, "seq": index}}
                 for index, (original_us, op, key, value, origin) in enumerate(_ROWS, 1)
                 if index > position)
