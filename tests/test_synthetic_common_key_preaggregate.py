"""Run one synthetic order/order-line merge without multiplying either fact."""
from collections import Counter

from generalization.cli import _load
from generalization.source_v2.common_key_preaggregate import CombinedTotals, prepare_synthetic_fact_merge
from test_elp_source_validate import _example


def test_preaggregate_both_sides_before_merging_on_declared_order_key():
    relationships = tuple(_load(_example())["relationships"])
    orders = (("a", 100), ("b", 50), ("c", 80))
    lines = (("a", 1, 10), ("b", 1, 7), ("a", 2, -3), ("c", 1, 4), ("c", 2, 8))
    ready = prepare_synthetic_fact_merge(relationships, orders, lines, input_form="preaggregated")
    assert (ready.status, ready.reason, ready.execution_ready) == ("ready_offline", None, False)
    assert ready.rows == (CombinedTotals("a", 1, 100, 2, 7), CombinedTotals("b", 1, 50, 1, 7),
                          CombinedTotals("c", 1, 80, 2, 12))
    assert sum(r.order_count for r in ready.rows) == len(orders)
    assert sum(r.order_sum for r in ready.rows) == sum(value for _, value in orders)
    assert sum(r.line_count for r in ready.rows) == len(lines)
    assert sum(r.line_sum for r in ready.rows) == sum(value for _, _, value in lines)

    # Month labels are fixture evidence only; compare original orders and merged rows independently.
    fixture_months = {"a": "2026-01", "b": "2026-01", "c": "2026-02"}
    expected: Counter[str] = Counter()
    actual: Counter[str] = Counter()
    for key, value in orders:
        expected[fixture_months[key]] += value
    for row in ready.rows:
        actual[fixture_months[row.order_key]] += row.order_sum
    assert actual == expected == {"2026-01": 150, "2026-02": 80}
    print(f"{ready.status}: {ready.rows}; order_sum_by_fixture_month={dict(actual)}; execution_ready=False")

    # The same inputs would repeat orders a and c, but the existing gate refuses a raw merge.
    denied = prepare_synthetic_fact_merge(relationships, orders, lines, input_form="raw")
    assert (denied.status, denied.reason, denied.rows) == ("reject", "path[0]:raw_cross_grain_fanout", ())
    assert denied.execution_ready is False
    print(f"{denied.status}: {denied.reason}; rows={denied.rows}; execution_ready=False")
    # Without matching key sets, this fixture does not claim an outer-join policy.
    unmatched = prepare_synthetic_fact_merge(relationships, orders, lines[:1], input_form="preaggregated")
    assert (unmatched.status, unmatched.reason, unmatched.rows) == ("unknown", "unmatched_common_key", ())
    duplicate = prepare_synthetic_fact_merge(relationships, orders, (*lines, lines[0]), input_form="preaggregated")
    assert (duplicate.status, duplicate.reason, duplicate.rows) == ("reject", "duplicate_fixture_grain", ())
