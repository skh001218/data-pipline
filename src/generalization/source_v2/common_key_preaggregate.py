"""Exercise the v19 cross-grain boundary for one explicitly synthetic order/line path."""
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Literal

from .fanout import EdgeEvidence, Step, decide_fanout


_ORDERS = "orders.order_id"
_LINES = "order_items.order_id"


@dataclass(frozen=True)
class CombinedTotals:
    order_key: str
    order_count: int
    order_sum: int
    line_count: int
    line_sum: int


@dataclass(frozen=True)
class SyntheticFactMerge:
    status: Literal["ready_offline", "unknown", "reject"]
    reason: str | None = None
    rows: tuple[CombinedTotals, ...] = ()
    execution_ready: Literal[False] = field(default=False, init=False)


def prepare_synthetic_fact_merge(
    relationships: tuple[str, ...], orders: tuple[tuple[str, int], ...],
    lines: tuple[tuple[str, int, int], ...], *, input_form: Literal["raw", "preaggregated"],
) -> SyntheticFactMerge:
    """Use one fixed synthetic reverse traversal; preaggregate internally before merging.

    Order ID and (order ID, line number) are the respective fixture row keys.
    The shared key is order ID, and unequal key coverage is held rather than
    inventing an inner/outer retention policy. Values are synthetic integers.
    """
    # Bind only the directly declared fact edge; never discover or select another path.
    pairs = [tuple(part.strip() for part in edge.split("->")) for edge in relationships]
    declared = (_LINES, _ORDERS)
    if pairs.count(declared) != 1 or (_ORDERS, _LINES) in pairs:
        return SyntheticFactMerge("unknown", "unconfirmed_fact_edge")
    if input_form not in ("raw", "preaggregated"):
        return SyntheticFactMerge("unknown", "unconfirmed_input_form")
    if (any(type(key) is not str or not key or type(value) is not int for key, value in orders)
            or any(type(key) is not str or not key or type(line_no) is not int or type(value) is not int
                   for key, line_no, value in lines)):
        return SyntheticFactMerge("reject", "invalid_fixture_grain")
    if (len({key for key, _ in orders}) != len(orders)
            or len({(key, number) for key, number, _ in lines}) != len(lines)):
        return SyntheticFactMerge("reject", "duplicate_fixture_grain")

    # The declared arrow is line→order; traversing order→line is expanding.
    def decide(*, preaggregated: bool):
        proof = EdgeEvidence(
            cardinality="many_to_one", key_verified=True, scd2_match="not_applicable",
            grain_relation="cross_grain", input_form=input_form,
            both_sides_own_grain=preaggregated, both_sides_common_key_unique=preaggregated,
            common_key_endpoints=(_ORDERS, _LINES) if preaggregated else None,
        )
        return decide_fanout(relationships, [Step(pairs.index(declared), _ORDERS, _LINES, proof)],
                             measure_table="orders", target_table="order_items",
                             measure_side_proven=True, path_resolved_unique=True)

    if input_form == "raw":
        verdict = decide(preaggregated=False)
        return SyntheticFactMerge("reject" if verdict.status == "reject" else "unknown", verdict.reasons[0])

    # Each fact is reduced independently; dictionary keys enforce one output row
    # per common key on each side, before any cross-side row is constructed.
    order_totals = {key: (1, value) for key, value in orders}
    line_totals: dict[str, tuple[int, int]] = defaultdict(lambda: (0, 0))
    for key, _, value in lines:
        count, total = line_totals[key]
        line_totals[key] = count + 1, total + value
    if order_totals.keys() != line_totals.keys():
        return SyntheticFactMerge("unknown", "unmatched_common_key")
    verdict = decide(preaggregated=True)
    if verdict.status != "safe":
        return SyntheticFactMerge("reject" if verdict.status == "reject" else "unknown", verdict.reasons[0])
    result = tuple(CombinedTotals(key, *order_totals[key], *line_totals[key]) for key in sorted(order_totals))
    return SyntheticFactMerge("ready_offline", rows=result)
