"""Plan one two-hop synthetic category join and preserve facts with absent keys."""
from collections import Counter
from dataclasses import dataclass, field
from typing import Literal

from .fanout import EdgeEvidence, Step, decide_fanout


_ROUTE = (("order_items.product_id", "products.product_id"),
          ("products.category_id", "categories.category_id"))
_APPROVED_EDGES = frozenset((*_ROUTE, ("order_items.order_id", "orders.order_id"),
                             ("orders.customer_id", "customers.customer_id")))


@dataclass(frozen=True)
class CategoryGroup:
    category_key: str | None
    item_count: int

    @property
    def unknown_label(self) -> str | None:
        # Display text does not share the ID space with an actual category key.
        return "알 수 없음" if self.category_key is None else None


@dataclass(frozen=True)
class SyntheticCategoryPlan:
    status: Literal["ready_offline", "unknown", "reject"]
    reason: str | None = None
    groups: tuple[CategoryGroup, ...] = ()
    execution_ready: Literal[False] = field(default=False, init=False)


def _key(value: object) -> bool:
    return type(value) is str and bool(value)


def plan_synthetic_category_counts(
    relationships: tuple[str, ...], item_product_keys: tuple[str | None, ...],
    product_snapshot: tuple[tuple[str, str | None], ...] | None,
    category_keys: tuple[str, ...] | None,
) -> SyntheticCategoryPlan:
    """Check one pinned route against complete, preselected synthetic dimension snapshots.

    This fixture has no version selection. It does not prove the real product
    SCD2 alignment or define a strategy for non-null dangling references.
    """
    # Pin the approved graph, so unknown paths, extra edges and duplicate edges
    # cannot be silently selected. Two hops is a fixture shape, not a global cap.
    pairs = [tuple(endpoint.strip() for endpoint in edge.split("->")) for edge in relationships]
    if len(pairs) != len(_APPROVED_EDGES) or set(pairs) != _APPROVED_EDGES:
        return SyntheticCategoryPlan("unknown", "unconfirmed_two_hop_path")
    if product_snapshot is None or category_keys is None:
        return SyntheticCategoryPlan("unknown", "unconfirmed_dimension_keys")
    if (any(not _key(key) for key in category_keys)
            or any(not _key(key) or (category is not None and not _key(category))
                   for key, category in product_snapshot)
            or any(key is not None and not _key(key) for key in item_product_keys)):
        return SyntheticCategoryPlan("reject", "invalid_synthetic_join_key")

    # Check exact fixture key uniqueness before constructing either lookup index.
    products = dict(product_snapshot)
    categories = set(category_keys)
    if len(products) != len(product_snapshot) or len(categories) != len(category_keys):
        return SyntheticCategoryPlan("reject", "duplicate_dimension_key")
    proof = EdgeEvidence(cardinality="many_to_one", key_verified=True, scd2_match="not_applicable")
    steps = [Step(pairs.index((left, right)), left, right, proof) for left, right in _ROUTE]
    verdict = decide_fanout(relationships, steps, measure_table="order_items", target_table="categories",
                           measure_side_proven=True, path_resolved_unique=True)
    if verdict.status != "safe":
        return SyntheticCategoryPlan("reject" if verdict.status == "reject" else "unknown", verdict.reasons[0])

    counts: Counter[str | None] = Counter()
    for key in item_product_keys:
        # Explicit missing keys at either hop remain in the same unknown group.
        if key is not None and key not in products:
            return SyntheticCategoryPlan("unknown", "unmatched_nonnull_key")
        category = products[key] if key is not None else None
        if category is not None and category not in categories:
            return SyntheticCategoryPlan("unknown", "unmatched_nonnull_key")
        counts[category] += 1
    ordered = sorted(counts.items(), key=lambda entry: (entry[0] is None, entry[0] or ""))
    return SyntheticCategoryPlan("ready_offline", groups=tuple(CategoryGroup(*entry) for entry in ordered))
