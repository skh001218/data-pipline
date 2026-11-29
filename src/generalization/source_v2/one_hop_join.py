"""Count only local synthetic facts on the pinned order-item to order edge."""
from collections import Counter
from dataclasses import dataclass, field
from typing import Literal

from .fanout import EdgeEvidence, Step, decide_fanout, relationship_endpoints


_ROUTE = ('order_items.order_id', 'orders.order_id')


@dataclass(frozen=True)
class OrderGroup:
    order_key: str | None
    item_count: int

    @property
    def unknown_label(self) -> str | None:
        # Match the two-hop rule: display the sentinel without using it as an ID.
        return '알 수 없음' if self.order_key is None else None


@dataclass(frozen=True)
class SyntheticOrderPlan:
    status: Literal['ready_offline', 'unknown', 'reject']
    reason: str | None = None
    groups: tuple[OrderGroup, ...] = ()
    execution_ready: Literal[False] = field(default=False, init=False)


def _key(value: object) -> bool:
    return type(value) is str and bool(value)


def plan_synthetic_order_counts(
    relationships: tuple[str, ...], item_order_keys: tuple[str | None, ...],
    order_keys: tuple[str, ...] | None,
) -> SyntheticOrderPlan:
    """Use only the single declared edge and an explicit synthetic order snapshot."""
    if len(relationships) != 1 or relationship_endpoints(relationships[0]) != _ROUTE:
        return SyntheticOrderPlan('unknown', 'unconfirmed_one_hop_path')
    if order_keys is None:
        return SyntheticOrderPlan('unknown', 'unconfirmed_dimension_keys')
    if (any(not _key(key) for key in order_keys)
            or any(key is not None and not _key(key) for key in item_order_keys)):
        return SyntheticOrderPlan('reject', 'invalid_synthetic_join_key')

    # Establish exact order-key uniqueness before attesting the many-to-one fixture edge.
    orders = set(order_keys)
    if len(orders) != len(order_keys):
        return SyntheticOrderPlan('reject', 'duplicate_dimension_key')
    proof = EdgeEvidence(cardinality='many_to_one', key_verified=True, scd2_match='not_applicable')
    verdict = decide_fanout(relationships, (Step(0, *_ROUTE, proof),), measure_table='order_items',
                           target_table='orders', measure_side_proven=True, path_resolved_unique=True)
    if verdict.status != 'safe':
        return SyntheticOrderPlan('reject' if verdict.status == 'reject' else 'unknown', verdict.reasons[0])

    # As in the two-hop fixture, only an absent key belongs to the unknown group.
    if any(key is not None and key not in orders for key in item_order_keys):
        return SyntheticOrderPlan('unknown', 'unmatched_nonnull_key')
    counts = Counter(item_order_keys)
    ordered = sorted(counts.items(), key=lambda entry: (entry[0] is None, entry[0] or ''))
    return SyntheticOrderPlan('ready_offline', groups=tuple(OrderGroup(*entry) for entry in ordered))
