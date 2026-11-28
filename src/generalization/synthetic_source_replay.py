"""Generate the v19 P2 offline source schedule, never production events or DB writes."""
from dataclasses import dataclass
from hashlib import sha256
import json

from ingest.stream_replay import replay_event_us


# Reuse the existing synthetic tier transition without modifying the mixed replay schedule.
_CUSTOMER_KEY = "fixture-customer"
_CUSTOMER_TABLE = "customers"
_CUSTOMER_ID_COLUMN = "customer_id"
_CUSTOMER_ID = "fixture-customer-id"
_CUSTOMER_INSERT = (0, "INSERT", _CUSTOMER_KEY, "fixture-tier-a", "replay")
_CUSTOMER_UPDATE = (6, "UPDATE", _CUSTOMER_KEY, "fixture-tier-b", "simulated_change")
_CUSTOMER_ROWS = tuple(
    (offset, op, key, ((_CUSTOMER_ID_COLUMN, _CUSTOMER_ID), ("value", tier)), origin)
    for offset, op, key, tier, origin in (_CUSTOMER_INSERT, _CUSTOMER_UPDATE)
)


# Only fictional keys and values: this is not a physical table contract, and a
# real Online Retail II credit invoice is never paired with a real order here.
_ROWS = (
    (0, "INSERT", "fixture-order", "paid", "replay"),
    _CUSTOMER_INSERT,
    (4, "UPDATE", "fixture-order", "cancelled", "simulated_change"),
    _CUSTOMER_UPDATE,
    (8, "INSERT", "fixture-delete-target", "fixture-value", "simulated_change"),
    (10, "DELETE", "fixture-delete-target", None, "simulated_change"),
)


# Explicit full after-images for a separate orders fixture. The cancellation
# retains this fixture's paid_at; it does not define an operational cancellation policy.
_ORDER_ROWS = (
    (0, "INSERT", "fixture-order", (("status", "paid"), ("paid_at", "2026-01-01T10:00:00Z")), "replay"),
    (4, "UPDATE", "fixture-order", (("status", "cancelled"), ("paid_at", "2026-01-01T10:00:00Z")), "simulated_change"),
    (8, "DELETE", "fixture-order", None, "simulated_change"),
)


# This separate CDC plan explicitly stores the contract's business identifier beside the envelope key.
_CONTRACT_ORDER_TABLE = "orders"
_CONTRACT_ORDER_ROLE = "entity_state"
_CONTRACT_ORDER_KEY = "order_id"
_CONTRACT_ORDER_ID = "contract-order-1"
_CONTRACT_ORDER_ROWS = (
    (0, "INSERT", "cdc-fixture-order",
     ((_CONTRACT_ORDER_KEY, _CONTRACT_ORDER_ID), ("status", "paid")), "replay"),
    (4, "UPDATE", "cdc-fixture-order",
     ((_CONTRACT_ORDER_KEY, _CONTRACT_ORDER_ID), ("status", "cancelled")), "simulated_change"),
)


# The opt-in CDC scenario carries explicit UTC event fields, separate from replay offsets.
_CONTRACT_EVENT_TARGET = (
    (_CONTRACT_ORDER_KEY, "target-order"), ("created_at", "2026-01-01T00:00:01Z"),
    ("paid_at", "2026-01-01T00:00:02Z"), ("cancelled_at", "2026-01-01T00:00:04Z"),
)
_CONTRACT_EVENT_CONTROL = (
    (_CONTRACT_ORDER_KEY, "control-order"), ("created_at", "2026-01-02T00:00:01Z"),
    ("paid_at", "2026-01-02T00:00:02Z"), ("cancelled_at", "2026-01-02T00:00:04Z"),
)
_CONTRACT_EVENT_CORRECTION = tuple(
    (field, "2026-01-01T00:00:03Z" if field == "paid_at" else value)
    for field, value in _CONTRACT_EVENT_TARGET
)
_CONTRACT_ORDER_EVENT_ROWS = (
    (0, "INSERT", "cdc-target", _CONTRACT_EVENT_TARGET, "replay"),
    (1, "INSERT", "cdc-control", _CONTRACT_EVENT_CONTROL, "replay"),
    (2, "UPDATE", "cdc-target", _CONTRACT_EVENT_CORRECTION, "replay"),
    (3, "DELETE", "cdc-target", None, "simulated_change"),
)


# The tier-join fixture uses explicit business IDs and UTC paid_at values around the commit boundary.
_CONTRACT_ORDER_TIER_ROWS = tuple(
    (offset, 'INSERT', cdc_key, ((_CONTRACT_ORDER_KEY, order_id), (_CUSTOMER_ID_COLUMN, customer_id),
                                ('paid_at', paid_at)), 'replay')
    for offset, cdc_key, order_id, customer_id, paid_at in (
        (0, 'cdc-1', 'before', _CUSTOMER_ID, '2500-01-01T00:00:00.000000Z'),
        (1, 'cdc-2', 'boundary', _CUSTOMER_ID, '2500-01-01T00:00:00.000001Z'),
        (2, 'cdc-3', 'no-version', _CUSTOMER_KEY, '2500-01-01T00:00:00.000001Z'),
    )
)


# A separate schedule keeps the original order fixture and its saved tokens unchanged.
_KEYED_ORDER_ROWS = (
    (0, "INSERT", "fixture-order-before",
     (("customer_id", "fixture-customer"), ("paid_at", "2500-01-01T00:00:00.000000Z")), "replay"),
    (4, "INSERT", "fixture-order-boundary",
     (("customer_id", "fixture-customer"), ("paid_at", "2500-01-01T00:00:00.000001Z")), "replay"),
)


# The opt-in fixture shares the insert payloads, but owns its mutation schedule and identity.
_KEYED_ORDER_MUTATION_ROWS = _KEYED_ORDER_ROWS + (
    (8, "UPDATE", "fixture-order-before",
     (("customer_id", "fixture-customer"), ("paid_at", "2500-01-01T00:00:00.000002Z")), "simulated_change"),
    (12, "DELETE", "fixture-order-before", None, "simulated_change"),
)


# Minute-scale source times make the short and long overlap windows distinguishable.
_MINUTE_US = 60_000_000
_INCREMENTAL_OVERLAP_ROWS = (
    (20 * _MINUTE_US, "INSERT", "late", "late", "replay"),
    (29 * _MINUTE_US, "INSERT", "seen", "seen", "replay"),
    (35 * _MINUTE_US, "INSERT", "new", "new", "replay"),
)
_INCREMENTAL_FIXTURES = {
    "fixture_incremental": ("p2-synthetic-incremental-replay-v1", _ROWS),
    "fixture_incremental_overlap": ("p2-synthetic-incremental-overlap-replay-v1", _INCREMENTAL_OVERLAP_ROWS),
}


@dataclass(frozen=True)
class SyntheticReplay:
    """Fixed scenario input; no file paths, real-data fields, sink or wall clock."""

    T0_us: int
    num: int
    den: int
    table: str = "fixture_state"
    keyed_orders: bool = False
    include_mutations: bool = False
    contract_orders: bool = False
    contract_order_events: bool = False
    contract_order_tiers: bool = False


def _fixture(plan: SyntheticReplay) -> tuple[str, tuple]:
    # Keep the legacy namespace and rows unchanged so saved tokens remain valid.
    if plan.contract_order_tiers:
        if (plan.contract_orders and plan.table == _CONTRACT_ORDER_TABLE and not plan.contract_order_events
                and not plan.keyed_orders and not plan.include_mutations):
            return "p2-synthetic-cdc-contract-order-tiers-v1", _CONTRACT_ORDER_TIER_ROWS
        raise ValueError("unsupported_synthetic_replay_table")
    if plan.contract_order_events:
        if (plan.contract_orders and plan.table == _CONTRACT_ORDER_TABLE
                and not plan.keyed_orders and not plan.include_mutations):
            return "p2-synthetic-cdc-contract-order-events-v1", _CONTRACT_ORDER_EVENT_ROWS
        raise ValueError("unsupported_synthetic_replay_table")
    if plan.contract_orders:
        if plan.table == _CONTRACT_ORDER_TABLE and not plan.keyed_orders and not plan.include_mutations:
            return "p2-synthetic-cdc-contract-orders-v1", _CONTRACT_ORDER_ROWS
        raise ValueError("unsupported_synthetic_replay_table")
    if plan.include_mutations:
        if plan.keyed_orders and plan.table == "orders":
            return "p2-synthetic-keyed-order-mutations-replay-v1", _KEYED_ORDER_MUTATION_ROWS
        raise ValueError("unsupported_synthetic_replay_table")
    if plan.keyed_orders and plan.table == "orders":
        return "p2-synthetic-keyed-orders-replay-v1", _KEYED_ORDER_ROWS
    if not plan.keyed_orders and plan.table == _CUSTOMER_TABLE:
        return "p2-synthetic-cdc-customer-tier-v1", _CUSTOMER_ROWS
    if not plan.keyed_orders and plan.table in _INCREMENTAL_FIXTURES:
        return _INCREMENTAL_FIXTURES[plan.table]
    if plan.table == "fixture_state" and not plan.keyed_orders:
        return "p2-synthetic-replay-v1", _ROWS
    if plan.table == "orders":
        return "p2-synthetic-orders-replay-v1", _ORDER_ROWS
    raise ValueError("unsupported_synthetic_replay_table")


def _schedule(plan: SyntheticReplay, rows: tuple) -> tuple[int, ...]:
    # Reuse Stage 5's integer speed/overflow rules with a synthetic time origin.
    return tuple(replay_event_us(T0_us=plan.T0_us, t0_us=0, original_us=row[0],
                                 num=plan.num, den=plan.den) for row in rows)


def build_synthetic_replay(*, T0_us: int, num: int, den: int) -> SyntheticReplay:
    plan = SyntheticReplay(T0_us, num, den)
    _schedule(plan, _ROWS)  # Refuse invalid clocks even if the consumer never requests rows.
    return plan


def build_synthetic_incremental_replay(
    *, T0_us: int, num: int, den: int, overlap_fixture: bool = False,
) -> SyntheticReplay:
    """Opt into explicit original times; retain the scalar fixture for #210 compatibility."""
    table = "fixture_incremental_overlap" if overlap_fixture else "fixture_incremental"
    plan = SyntheticReplay(T0_us, num, den, table=table)
    _, rows = _fixture(plan)
    _schedule(plan, rows)
    return plan


def build_synthetic_order_replay(*, T0_us: int, num: int, den: int) -> SyntheticReplay:
    """Select the explicit synthetic orders fixture without changing the scalar scenario."""
    plan = SyntheticReplay(T0_us, num, den, table="orders")
    _schedule(plan, _ORDER_ROWS)
    return plan


def build_synthetic_contract_order_replay(
    *, T0_us: int, num: int, den: int, include_events: bool = False,
) -> SyntheticReplay:
    """Keep the state-only CDC example by default; opt into the event mutation lifecycle."""
    plan = SyntheticReplay(T0_us, num, den, table=_CONTRACT_ORDER_TABLE, contract_orders=True,
                           contract_order_events=include_events)
    _, rows = _fixture(plan)
    _schedule(plan, rows)
    return plan


def build_synthetic_contract_order_tier_replay(*, T0_us: int, num: int, den: int) -> SyntheticReplay:
    """Select paid orders for the confirmed customer tier join without changing legacy schedules."""
    plan = SyntheticReplay(T0_us, num, den, table=_CONTRACT_ORDER_TABLE, contract_orders=True,
                           contract_order_tiers=True)
    _schedule(plan, _CONTRACT_ORDER_TIER_ROWS)
    return plan


def build_synthetic_customer_tier_replay(*, T0_us: int, num: int, den: int) -> SyntheticReplay:
    """Select only the dedicated synthetic customer dimension and its tier changes."""
    plan = SyntheticReplay(T0_us, num, den, table=_CUSTOMER_TABLE)
    _schedule(plan, _CUSTOMER_ROWS)
    return plan


def replay_cdc_declaration(plan: SyntheticReplay) -> tuple[str, str, str] | None:
    """Expose only the selected fixture's declared table, CDC role, and source key."""
    _, rows = _fixture(plan)
    if rows is _CONTRACT_ORDER_ROWS or rows is _CONTRACT_ORDER_EVENT_ROWS or rows is _CONTRACT_ORDER_TIER_ROWS:
        return _CONTRACT_ORDER_TABLE, _CONTRACT_ORDER_ROLE, _CONTRACT_ORDER_KEY
    if rows is _CUSTOMER_ROWS:
        return _CUSTOMER_TABLE, "dimension", _CUSTOMER_ID_COLUMN
    return None


def build_synthetic_keyed_order_replay(
    *, T0_us: int, num: int, den: int, include_mutations: bool = False,
) -> SyntheticReplay:
    """Choose the insert-only keyed fixture or opt into its correction and deletion."""
    plan = SyntheticReplay(T0_us, num, den, table="orders", keyed_orders=True, include_mutations=include_mutations)
    _, rows = _fixture(plan)
    _schedule(plan, rows)
    return plan


def replay_after(plan: SyntheticReplay, checkpoint: dict[str, object] | None = None) -> tuple[dict, ...]:
    """Offer the strict suffix after a caller-confirmed sequence, without saving it.

    The caller must persist a row's checkpoint only after applying that row.
    This function proves deterministic resumption from that boundary, not atomic
    sink/checkpoint durability or exactly-once delivery on a live system.
    """
    namespace, rows = _fixture(plan)
    due = _schedule(plan, rows)
    # Bind the resume token to the ordered fixture (including its payloads) and clock.
    serial = json.dumps([namespace, plan.T0_us, plan.num, plan.den, rows],
                        separators=(",", ":"), allow_nan=False).encode("utf-8")
    digest = sha256(serial).hexdigest()
    position = 0
    if checkpoint is not None:
        if not isinstance(checkpoint, dict) or set(checkpoint) != {"schedule_sha256", "seq"}:
            raise ValueError("replay_checkpoint_mismatch")
        seq = checkpoint["seq"]
        if (checkpoint["schedule_sha256"] != digest or type(seq) is not int
                or not 1 <= seq <= len(rows)):
            raise ValueError("replay_checkpoint_mismatch")
        position = seq

    # Equal timestamps use the declared fixture order (sequence), including on resume.
    offered = []
    for index, (original_us, op, key, value, origin) in enumerate(rows, 1):
        if index <= position:
            continue
        event = {"synthetic_only": True, "seq": index, "due_us": due[index - 1],
                 "op": op, "key": key}
        if plan.table in ("orders", _CUSTOMER_TABLE):
            # Build a fresh after-image using the explicit fixture fields, not the clock.
            event["after"] = None if value is None else dict(value, key=key, data_origin=origin)
        else:
            event["value"] = value
        # Only the new plans expose the explicit source clock; legacy wire bytes stay unchanged.
        if plan.table in _INCREMENTAL_FIXTURES:
            event["original_us"] = original_us
        event["data_origin"] = origin
        event["checkpoint"] = {"schedule_sha256": digest, "seq": index}
        offered.append(event)
    return tuple(offered)
