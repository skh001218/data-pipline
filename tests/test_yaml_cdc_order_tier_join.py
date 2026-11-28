"""Join explicit synthetic order times to customer tiers restored from YAML CDC."""
from pathlib import Path

import pytest

from generalization.cdc_offline import OfflineCDC
from generalization.source_v2.confirmed_cdc import capture_replay_batch_from_yaml
from generalization.synthetic_order_customer_tier_join import SyntheticOrder, join_confirmed_customer_tiers
from generalization.synthetic_source_replay import build_synthetic_customer_tier_replay


def test_yaml_customer_history_joins_orders_after_file_reopen(tmp_path):
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    raw = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    root = tmp_path / 'customers'
    session = OfflineCDC.start_local(root, snapshot={'customers': []}, checkpoint=0)
    plan = build_synthetic_customer_tier_replay(T0_us=100, num=2, den=1)
    # Capture both tiers with explicit commit times independent of replay and order times.
    result = capture_replay_batch_from_yaml(
        session, raw, table='customers', plan=plan, customer_commit_us={1: 1000, 2: 2000},
    )
    assert result is not None and result[0].position == 2
    reopened = OfflineCDC.reopen_local(root)
    assert reopened.checkpoint == reopened.applied_count == 2
    orders = (
        SyntheticOrder('before', 'fixture-customer-id', 1999),
        SyntheticOrder('boundary', 'fixture-customer-id', 2000),
    )
    expected = (('before', 'fixture-tier-a'), ('boundary', 'fixture-tier-b'))
    assert join_confirmed_customer_tiers(reopened, orders, customer_table='customers') == expected

    # The CDC envelope key is not the declared business key; a mixed batch must raise, not return a subset.
    unmatched = SyntheticOrder('no-version', 'fixture-customer', 2000)
    pointer = (root / 'checkpoint.json').read_bytes()
    with pytest.raises(ValueError, match='^event_without_scd2_version$'):
        join_confirmed_customer_tiers(reopened, (*orders, unmatched), customer_table='customers')
    assert (root / 'checkpoint.json').read_bytes() == pointer
    assert join_confirmed_customer_tiers(reopened, orders, customer_table='customers') == expected
