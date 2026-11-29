"""Exercise the pinned order join with local synthetic inputs only."""
import pytest

from generalization.source_v2 import one_hop_join
from generalization.source_v2.fanout import Decision


_EDGE = ('order_items.order_id -> orders.order_id',)
_ITEMS = ('o1', None, 'o1', 'o2', None)
_ORDERS = ('o1', 'o2', '알 수 없음')


def test_many_details_per_order_and_missing_keys_are_preserved():
    # Repeated foreign keys are facts; a real order named like the label is still a distinct member.
    items = (*_ITEMS, '알 수 없음')
    result = one_hop_join.plan_synthetic_order_counts(_EDGE, items, _ORDERS)
    groups = [(g.order_key, g.unknown_label, g.item_count) for g in result.groups]
    assert (result.status, result.reason, result.execution_ready) == ('ready_offline', None, False)
    assert groups == [('o1', None, 2), ('o2', None, 1), ('알 수 없음', None, 1), (None, '알 수 없음', 2)]
    assert sum(g.item_count for g in result.groups) == len(items)
    print(f'{result.status}: groups={groups}; input={len(items)}; execution_ready={result.execution_ready}')


@pytest.mark.parametrize(('edges', 'items', 'orders', 'status', 'reason'), [
    (_EDGE, _ITEMS, (*_ORDERS, 'o1'), 'reject', 'duplicate_dimension_key'),
    (_EDGE, (*_ITEMS, 'absent'), _ORDERS, 'unknown', 'unmatched_nonnull_key'),
    (_EDGE, _ITEMS, None, 'unknown', 'unconfirmed_dimension_keys'),
    (_EDGE, (*_ITEMS, ''), _ORDERS, 'reject', 'invalid_synthetic_join_key'),
    ((), _ITEMS, _ORDERS, 'unknown', 'unconfirmed_one_hop_path'),
    ((_EDGE[0], _EDGE[0]), _ITEMS, _ORDERS, 'unknown', 'unconfirmed_one_hop_path'),
    (('orders.order_id -> order_items.order_id',), _ITEMS, _ORDERS, 'unknown', 'unconfirmed_one_hop_path'),
    (('order_items.product_id -> products.product_id',), _ITEMS, _ORDERS, 'unknown', 'unconfirmed_one_hop_path'),
])
def test_failures_return_no_partial_groups(edges, items, orders, status, reason):
    result = one_hop_join.plan_synthetic_order_counts(edges, items, orders)
    assert (result.status, result.reason, result.groups, result.execution_ready) == (status, reason, (), False)
    print(f'{result.status}: {result.reason}; groups={result.groups}')


def test_fanout_rejection_is_not_bypassed(monkeypatch):
    # Inspect the exact pinned step before returning a forced guard rejection.
    def refuse(relationships, steps, **scope):
        assert relationships == _EDGE and len(steps) == 1
        (step,) = steps
        assert (step.relationship_index, step.from_endpoint, step.to_endpoint) == (
            0, 'order_items.order_id', 'orders.order_id',
        )
        assert step.evidence.cardinality == 'many_to_one' and step.evidence.key_verified is True
        assert scope == {'measure_table': 'order_items', 'target_table': 'orders',
                         'measure_side_proven': True, 'path_resolved_unique': True}
        return Decision('reject', ('synthetic_guard_rejected',))

    monkeypatch.setattr(one_hop_join, 'decide_fanout', refuse)
    result = one_hop_join.plan_synthetic_order_counts(_EDGE, _ITEMS, _ORDERS)
    assert (result.status, result.reason, result.groups) == ('reject', 'synthetic_guard_rejected', ())
