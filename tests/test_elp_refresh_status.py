"""Exercise refresh status via the executable launcher without an installed elp."""
import json
import os
from pathlib import Path
import subprocess
import sys
from unittest.mock import patch

import pytest

from generalization.cdc_offline import LocalCDCCheckpointStorageError, OfflineCDC
from generalization.incremental_raw_confirmation import (
    LocalIncrementalCheckpointStorageError, SyntheticIncrementalCapture,
)
from generalization.source_v2.confirmed_cdc import capture_replay_batch_from_yaml
from generalization.source_v2.confirmed_incremental import confirm_incremental_from_yaml
from generalization.synthetic_source_replay import build_synthetic_contract_order_replay

ROOT = Path(__file__).resolve().parents[1]


def _run(tmp_path, *args):
    # The launcher loads this candidate's src without inherited environment or credentials.
    return subprocess.run([str(ROOT / 'scripts/elp'), 'refresh', 'status', *map(str, args)],
                          cwd=tmp_path, capture_output=True, text=True, timeout=10,
                          env={'PATH': str(Path(sys.executable).parent) + os.pathsep + os.defpath,
                               'LANG': 'C.UTF-8', 'PYTHONDONTWRITEBYTECODE': '1'})


@pytest.mark.parametrize(('table', 'method', 'position', 'unit'), [
    ('app_events', 'incremental', 1_800_000_001, 'utc_epoch_microseconds'),
    ('orders', 'cdc', 3, 'synthetic_cdc_position'),
])
def test_refresh_status_uses_verified_local_positions(tmp_path, table, method, position, unit):
    doc = (ROOT / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    raw = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    config, root = tmp_path / 'private-config.yml', tmp_path / 'private-store'
    config.write_bytes(raw)
    if method == 'incremental':
        incremental = SyntheticIncrementalCapture(root, watermark_us=1_800_000_000)
        confirm_incremental_from_yaml(incremental, raw, table=table,
                                     visible=[{'event_id': 'private-row', 'created_at': position,
                                               'data_origin': 'synthetic'}], cut_us=position)
        def confirm_next():
            # Stage a later watermark so a failed write would be visible if it advanced the pointer.
            with pytest.raises(LocalIncrementalCheckpointStorageError) as failure:
                confirm_incremental_from_yaml(
                    incremental, raw, table=table, cut_us=position + 1,
                    visible=[{'event_id': 'next-row', 'created_at': position + 1, 'data_origin': 'synthetic'}],
                )
            assert failure.value.last_confirmed_watermark_us == position
    else:
        session = OfflineCDC.start_local(root, snapshot={'orders': []}, checkpoint=0)
        plan = build_synthetic_contract_order_replay(T0_us=100, num=2, den=1, include_events=True)
        captured = capture_replay_batch_from_yaml(session, raw, table=table, plan=plan, limit=3,
                                                 slot_lag_bytes=17, retained_wal_bytes=29)
        assert captured is not None
        confirmation, token = captured
        assert confirmation.slot_lag_bytes == 17

        def confirm_next():
            # Resume the same replay so the attempted batch is beyond the stored position.
            with pytest.raises(LocalCDCCheckpointStorageError) as failure:
                capture_replay_batch_from_yaml(session, raw, table=table, plan=plan, checkpoint=token, limit=1)
            assert failure.value.last_confirmed_position == position
    # The command exposes availability explicitly without moving the persisted pointer.
    pointer = root / 'checkpoint.json'
    before = pointer.read_bytes()
    args = (config, '--table', table, '--local-root', root)
    observed = _run(tmp_path, *args)
    assert observed.returncode == 0 and not observed.stderr
    expected = {'source_id': 'shop_demo', 'table': table, 'capture': method,
                'position': position, 'position_unit': unit, 'last_refresh_at': None,
                'lag_seconds': None, 'failure_reason': None}
    assert json.loads(observed.stdout) == expected

    # Fail only the pointer replacement; keep library raw storage and verification real.
    replace = os.replace
    attempts = []

    def refuse_pointer(source, target):
        if target == pointer:
            attempts.append(target)
            raise OSError('private-pointer-error')
        return replace(source, target)

    with patch.object(os, 'replace', side_effect=refuse_pointer):
        confirm_next()
    assert attempts == [pointer] and pointer.read_bytes() == before
    # A fresh process still observes the confirmed position, not the transient error.
    reopened = _run(tmp_path, *args)
    assert reopened.returncode == 0 and not reopened.stderr
    assert json.loads(reopened.stdout) == expected
    config.write_bytes(raw.replace(b'source_id: shop_demo', b'source_id: private-other', 1))
    failed = _run(tmp_path, *args)
    assert failed.returncode == 2 and not failed.stderr
    assert json.loads(failed.stdout) == {'error': 'local_capture_position_unavailable'}
    # Malformed YAML must not disclose its input or parser traceback either.
    config.write_bytes(b'connection: [private-secret')
    failed = _run(tmp_path, *args)
    assert failed.returncode == 2 and not failed.stderr
    assert json.loads(failed.stdout) == {'error': 'local_capture_position_unavailable'}
    assert pointer.read_bytes() == before


def test_refresh_status_requires_explicit_local_inputs_without_echo(tmp_path):
    result = _run(tmp_path, 'private-config.yml', '--table', 'private-table')
    assert result.returncode == 2 and result.stdout == ''
    assert result.stderr == 'elp refresh status: invalid_arguments\n'
    result = _run(tmp_path, 'private-config.yml', '--table', 'private-table', '--local-root',
                  'private-store', '--unknown=private-token')
    assert result.returncode == 2 and result.stdout == ''
    assert result.stderr == 'elp refresh status: invalid_arguments\n'
