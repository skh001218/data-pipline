"""Exercise the existing as-of join against selected, reopened customer history."""
import pytest

from generalization.cdc_offline import OfflineCDC
from generalization.synthetic_order_customer_tier_join import SyntheticOrder, join_confirmed_customer_tiers
from generalization.synthetic_replay_cdc import capture_replay_batch
from generalization.synthetic_source_replay import build_synthetic_replay


def test_order_event_time_matches_only_confirmed_customer_commit_intervals(tmp_path):
    # Distinct replay due times, commit times, and independently supplied order event times.
    plan = build_synthetic_replay(T0_us=100, num=2, den=1)
    root = tmp_path / 'orders-by-customer-tier'
    local = OfflineCDC.start_local(root, snapshot={'fixture_state': []}, checkpoint=0)
    orders = (
        SyntheticOrder('before', 'fixture-customer', 1999),
        SyntheticOrder('boundary', 'fixture-customer', 2000),
    )
    assert capture_replay_batch(local, plan, limit=2, customer_commit_us={2: 1000}) is not None
    reopened = OfflineCDC.reopen_local(root)
    assert reopened.checkpoint == 2
    assert join_confirmed_customer_tiers(reopened, orders) == (
        ('before', 'fixture-tier-a'), ('boundary', 'fixture-tier-a'),
    )

    assert capture_replay_batch(reopened, plan, limit=2, customer_commit_us={4: 2000}) is not None
    reopened = OfflineCDC.reopen_local(root)
    assert reopened.checkpoint == 4
    assert join_confirmed_customer_tiers(reopened, orders) == (
        ('before', 'fixture-tier-a'), ('boundary', 'fixture-tier-b'),
    )
    # A different explicit key cannot borrow the only available customer's history.
    wrong = SyntheticOrder('different-key', 'another-customer', 2000)
    with pytest.raises(ValueError, match='^event_without_scd2_version$'):
        join_confirmed_customer_tiers(reopened, (*orders, wrong))
