"""Exercise refresh status via the executable launcher without an installed elp."""
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from generalization.cdc_offline import OfflineCDC
from generalization.incremental_raw_confirmation import SyntheticIncrementalCapture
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
        capture = SyntheticIncrementalCapture(root, watermark_us=1_800_000_000)
        confirm_incremental_from_yaml(capture, raw, table=table,
                                     visible=[{'event_id': 'private-row', 'created_at': position,
                                               'data_origin': 'synthetic'}], cut_us=position)
    else:
        capture = OfflineCDC.start_local(root, snapshot={'orders': []}, checkpoint=0)
        plan = build_synthetic_contract_order_replay(T0_us=100, num=2, den=1, include_events=True)
        assert capture_replay_batch_from_yaml(capture, raw, table=table, plan=plan, limit=3) is not None
    # The command returns only known metadata and does not move the persisted pointer.
    pointer = root / 'checkpoint.json'
    before = pointer.read_bytes()
    args = (config, '--table', table, '--local-root', root)
    observed = _run(tmp_path, *args)
    assert observed.returncode == 0 and not observed.stderr
    assert json.loads(observed.stdout) == {'source_id': 'shop_demo', 'table': table, 'capture': method,
                                          'position': position, 'position_unit': unit}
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
