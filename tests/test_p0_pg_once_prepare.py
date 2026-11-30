"""Verify only the offline runner plan, never invoke a container engine."""
import json
from pathlib import Path
import subprocess
import sys

from generalization.p0_pg_once import prepare

ROOT = Path(__file__).resolve().parents[1]
IMAGE = 'sha256:' + 'a' * 64  # Format-only fixture, not a verified real image.
RUN = 'b' * 32


def test_bound_synthetic_inputs_and_closed_container_plan():
    process = subprocess.run([sys.executable, '-B', str(ROOT / 'scripts/prepare_p0_pg_once.py'),
                              '--run-id', RUN, '--image-id', IMAGE], cwd=ROOT,
                             capture_output=True, text=True, timeout=5, check=True)
    plan = json.loads(process.stdout)
    assert not process.stderr and plan['authorization'] == 'not_granted'
    assert set(plan['fixture_sha256']) == {'cdc.json', 'incremental.json', 'oracle.py'}
    args = plan['create_argv_preview']
    assert args[:2] == ['docker', 'create']
    assert {'--network=none', '--memory=512m', '--memory-swap=512m', '--cpus=1',
            '--pids-limit=64', '--read-only', '--pull=never', '--restart=no'} <= set(args)
    assert not any(v.startswith(('-p', '--publish', '--volume', '--mount', '--rm'))
                   for v in args[2:] if not v.startswith(('--pids-limit', '--pull')))
    assert len([v for v in args if v.startswith('--tmpfs=')]) == 3
    assert 'listen_addresses=' in args and plan['recovery']['retry_limit'] == 0
    assert plan['recovery']['match'] == ['new_full_container_id', 'run_label', 'image_id']
    assert plan['recovery']['first_failure'] == 'persist_before_removal'
    assert plan['native_status'] == 'not_run' and plan['decoder'] is None


def test_changed_fixture_is_refused_before_a_plan_is_emitted(tmp_path):
    files = ROOT / 'tests/fixtures/p0_capture'
    for path in files.iterdir():
        (tmp_path / path.name).write_bytes(path.read_bytes())
    with (tmp_path / 'incremental.json').open('ab') as handle:
        handle.write(b' ')
    try:
        prepare(tmp_path, RUN, IMAGE)
    except ValueError as error:
        assert str(error) == 'fixture_pin_mismatch:incremental.json'
    else:
        raise AssertionError('drifted fixture was accepted')
