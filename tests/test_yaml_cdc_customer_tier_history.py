"""Exercise the YAML customer CDC contract and reopened commit-time tiers."""
import json
from pathlib import Path
from unittest.mock import patch

import pytest

from generalization.cdc_offline import OfflineCDC
from generalization.source_v2.confirmed_cdc import capture_replay_batch_from_yaml
from generalization.source_v2.scd2_commit_history import SyntheticDimensionVersion
from generalization.synthetic_replay_customer_history import confirmed_customer_tier_versions
from generalization.synthetic_source_replay import (
    build_synthetic_customer_tier_replay,
    build_synthetic_replay,
)
from lake_io import LocalBackend
from lake_io.raw_reader import open_raw_container


def test_yaml_customer_capture_restores_commit_time_tiers(tmp_path):
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    raw = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    root, wrong_root = tmp_path / 'customers', tmp_path / 'wrong-table'
    session = OfflineCDC.start_local(root, snapshot={'customers': []}, checkpoint=0)
    wrong = OfflineCDC.start_local(wrong_root, snapshot={'fixture_state': []}, checkpoint=0)
    plan = build_synthetic_customer_tier_replay(T0_us=100, num=2, den=1)

    def evidence(current, path):
        # Compare the selected raw bytes as well as the durable pointer and confirmed rows.
        pointer = (path / 'checkpoint.json').read_bytes()
        record = json.loads(pointer)
        with open_raw_container(current._backend, record['name'], record['version']) as stream:
            payload = stream.read()
        return current.checkpoint, pointer, payload, current.rows('customers')

    # Missing commit evidence cannot be replaced by the replay clock or sequence.
    start = evidence(session, root)
    with pytest.raises(ValueError, match='^commit_time_unconfirmed$'):
        capture_replay_batch_from_yaml(session, raw, table='customers', plan=plan, limit=1)
    session = OfflineCDC.reopen_local(root)
    assert evidence(session, root) == start
    first = capture_replay_batch_from_yaml(session, raw, table='customers', plan=plan, limit=1,
                                          customer_commit_us={1: 1000})
    assert first is not None and first[0].position == first[1]['seq'] == 1
    session = OfflineCDC.reopen_local(root)
    assert confirmed_customer_tier_versions(session, table='customers') == (
        SyntheticDimensionVersion('fixture-customer-id', 'fixture-tier-a', 1000, None),
    )
    before, wrong_before = evidence(session, root), evidence(wrong, wrong_root)

    # Alter only the selected declaration; the sink and plan must also agree before replay.
    prefix, tail = raw.split(b'  customers:\n', 1)
    customer, suffix = tail.split(b'  products:', 1)
    variants = [prefix + b'  customers:\n' + customer.replace(old, new, 1) + b'  products:' + suffix
                for old, new in ((b'key: customer_id', b'key: key'),
                                 (b'history: scd2', b'history: current'),
                                 (b'role: dimension', b'role: entity_state'),
                                 (b'capture: cdc', b'capture: incremental'))]
    assert all(config != raw for config in variants)
    with patch('generalization.synthetic_replay_cdc.replay_after', side_effect=AssertionError('replay')) as replay, \
         patch.object(LocalBackend, 'ingest_raw', side_effect=AssertionError('raw write')) as write, \
         patch('generalization.cdc_offline._write_position', side_effect=AssertionError('pointer write')) as pointer:
        for index, config in enumerate(variants):
            reason = ('replay_cdc_declaration_mismatch' if index < 2 else
                      '(source_configuration_invalid|replay_cdc_declaration_mismatch)')
            with pytest.raises(ValueError, match=f'^{reason}$'):
                capture_replay_batch_from_yaml(session, config, table='customers', plan=plan,
                                               customer_commit_us={2: 2000})
        with pytest.raises(ValueError, match='^replay_cdc_declaration_mismatch$'):
            capture_replay_batch_from_yaml(session, raw, table='products', plan=plan)
        with pytest.raises(ValueError, match='^replay_cdc_declaration_mismatch$'):
            legacy = build_synthetic_replay(T0_us=100, num=2, den=1)
            capture_replay_batch_from_yaml(session, raw, table='customers', plan=legacy)
        with pytest.raises(ValueError, match='^replay_cdc_storage_target_mismatch$'):
            capture_replay_batch_from_yaml(wrong, raw, table='customers', plan=plan)
        replay.assert_not_called()
        write.assert_not_called()
        pointer.assert_not_called()
    session = OfflineCDC.reopen_local(root)
    assert evidence(session, root) == before and evidence(OfflineCDC.reopen_local(wrong_root), wrong_root) == wrong_before
    with pytest.raises(ValueError, match='^commit_time_unconfirmed$'):
        capture_replay_batch_from_yaml(session, raw, table='customers', plan=plan, customer_commit_us={1: 2000})
    assert evidence(OfflineCDC.reopen_local(root), root) == before

    second = capture_replay_batch_from_yaml(session, raw, table='customers', plan=plan, customer_commit_us={2: 2000})
    assert second is not None and second[0].position == second[1]['seq'] == 2
    session = OfflineCDC.reopen_local(root)
    assert session.checkpoint == session.applied_count == 2
    assert session.rows('customers') == [{'key': 'fixture-customer', 'customer_id': 'fixture-customer-id',
                                          'value': 'fixture-tier-b', 'data_origin': 'simulated_change'}]
    changes = session.confirmed_changes('customers', 'fixture-customer')
    assert [(change['lsn'], change['commit_us']) for change in changes] == [(1, 1000), (2, 2000)]
    versions = confirmed_customer_tier_versions(session, table='customers')
    assert versions == (SyntheticDimensionVersion('fixture-customer-id', 'fixture-tier-a', 1000, 2000),
                        SyntheticDimensionVersion('fixture-customer-id', 'fixture-tier-b', 2000, None))
    assert sum(version.is_current for version in versions) == 1
    for instant, tier in ((1999, 'fixture-tier-a'), (2000, 'fixture-tier-b')):
        assert [v.value for v in versions if v.valid_from_us <= instant and
                (v.valid_to_us is None or instant < v.valid_to_us)] == [tier]
