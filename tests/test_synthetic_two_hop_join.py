"""Verify the declared two-hop route with one tiny snapshot and independent totals."""
import pytest

from generalization.source_v2 import two_hop_join
from generalization.source_v2.fanout import Decision
from generalization.source_v2.two_hop_join import plan_synthetic_category_counts
from generalization.cli import _load
from test_elp_source_validate import _example


def test_two_hop_unknown_member_preserves_fact_count():
    relationships = tuple(_load(_example())["relationships"])
    items = ("p1", None, "p2", "p1", "p3")
    products = (("p1", "c1"), ("p2", None), ("p3", "c2"))
    categories = ("c1", "c2")

    def run(edges=relationships, snapshot=products, keys=categories):
        return plan_synthetic_category_counts(edges, items, snapshot, keys)

    result = run()
    assert result.status == "ready_offline" and result.execution_ready is False
    assert [(g.category_key, g.unknown_label, g.item_count) for g in result.groups] == [
        ("c1", None, 2), ("c2", None, 1), (None, "알 수 없음", 2),
    ]
    total = sum(group.item_count for group in result.groups)
    assert total == len(items)
    print(f"groups={[(g.category_key, g.unknown_label, g.item_count) for g in result.groups]}; "
          f"input={len(items)}; output_count={total}; execution_ready={result.execution_ready}")

    # Competing routes and missing uniqueness evidence cannot yield an executable choice.
    ambiguous = run((*relationships, "order_items.category_id -> categories.category_id"))
    missing = run(snapshot=None)
    duplicated = run(snapshot=(*products, ("p1", "c2")))
    for failed, reason in ((ambiguous, "unconfirmed_two_hop_path"), (missing, "unconfirmed_dimension_keys"),
                           (duplicated, "duplicate_dimension_key")):
        assert failed.reason == reason and failed.groups == () and failed.execution_ready is False
    assert run(keys=("c1",)).reason == "unmatched_nonnull_key"


@pytest.mark.parametrize(('items', 'expected'), [
    ((None,), (None, '알 수 없음', 1)),  # Missing first-hop FK.
    (('p2',), (None, '알 수 없음', 1)),  # Missing second-hop FK.
    (('p1',), ('알 수 없음', None, 1)),  # A real category ID is not the unknown sentinel.
])
def test_null_at_either_hop_keeps_one_fact(items, expected):
    edges = tuple(_load(_example())['relationships'])
    result = plan_synthetic_category_counts(edges, items, (('p1', '알 수 없음'), ('p2', None)), ('알 수 없음',))
    assert result.status == 'ready_offline' and not result.execution_ready
    assert [(g.category_key, g.unknown_label, g.item_count) for g in result.groups] == [expected]


def test_two_hop_failures_do_not_return_partial_counts(monkeypatch):
    edges = tuple(_load(_example())['relationships'])
    products, categories = (('p1', 'c1'),), ('c1',)
    for snapshot, keys, items, status, reason in (
        (products, ('c1', 'c1'), ('p1',), 'reject', 'duplicate_dimension_key'),
        (products, categories, ('p1', 'absent'), 'unknown', 'unmatched_nonnull_key'),
        ((*products, ('p2', 'absent')), categories, ('p1', 'p2'), 'unknown', 'unmatched_nonnull_key'),
    ):
        failed = plan_synthetic_category_counts(edges, items, snapshot, keys)
        assert (failed.status, failed.reason, failed.groups, failed.execution_ready) == (status, reason, (), False)

    # Prove that an existing fan-out rejection is respected, not bypassed by nulls.
    monkeypatch.setattr(two_hop_join, 'decide_fanout',
                        lambda *_args, **_kwargs: Decision('reject', ('fixture_fanout_rejected',)))
    failed = plan_synthetic_category_counts(edges, ('p1', None), products, categories)
    assert (failed.status, failed.reason, failed.groups, failed.execution_ready) == (
        'reject', 'fixture_fanout_rejected', (), False,
    )
