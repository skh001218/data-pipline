"""Exercise normal process exit and tokenless resume of the fixed mutation fixture."""
import json
import os
from pathlib import Path
import subprocess
import sys

from generalization.cdc_offline import OfflineCDC
from generalization.synthetic_order_customer_tier_join import join_confirmed_paid_order_tiers


_RUN = """
import json
import os
import sys
from calendar import timegm
from datetime import datetime
from pathlib import Path

sys.path.insert(0, sys.argv[1])
from generalization.cdc_offline import OfflineCDC
from generalization.synthetic_order_customer_tier_join import join_confirmed_paid_order_tiers
from generalization.synthetic_replay_cdc import capture_replay_batch
from generalization.synthetic_source_replay import build_synthetic_keyed_order_replay, build_synthetic_replay

orders_root, dim_root = map(Path, sys.argv[3:])
settings = dict(T0_us=100, num=2, den=1)
plan = build_synthetic_keyed_order_replay(**settings, include_mutations=True)


def state(orders, dim):
    return dict(position=orders.checkpoint, applied=orders.applied_count,
                rows=orders.rows('orders'), tiers=join_confirmed_paid_order_tiers(orders, dim))


if sys.argv[2] == 'confirm':
    # Pin the synthetic validity boundary independently of replay delivery times.
    boundary = timegm(datetime(2500, 1, 1).timetuple()) * 1_000_000 + 1
    dim = OfflineCDC.start_local(dim_root, snapshot={'fixture_state': []}, checkpoint=0)
    assert capture_replay_batch(dim, build_synthetic_replay(**settings), limit=4,
                                customer_commit_us={2: boundary - 1_000_000, 4: boundary}) is not None
    orders = OfflineCDC.start_local(orders_root, snapshot={'orders': []}, checkpoint=0)
    captured = capture_replay_batch(orders, plan, limit=3)
    assert captured is not None and captured[0].position == 3
    result = dict(corrected=state(orders, dim))
else:
    assert sys.argv[2] == 'resume'
    orders = OfflineCDC.reopen_local(orders_root)
    dim = OfflineCDC.reopen_local(dim_root)
    previous = state(orders, dim)
    # Omit the checkpoint argument entirely; only confirmed local files cross the process boundary.
    captured = capture_replay_batch(orders, plan)
    assert captured is not None and captured[0].position == 4
    orders = OfflineCDC.reopen_local(orders_root)
    final = state(orders, dim)
    pointer = orders_root / 'checkpoint.json'
    saved = pointer.read_bytes()
    assert capture_replay_batch(orders, plan) is None
    assert pointer.read_bytes() == saved and state(orders, dim) == final
    history = orders.confirmed_changes('orders', 'fixture-order-before')
    result = dict(previous=previous, final=final, operations=[[r['lsn'], r['op']] for r in history],
                  exhausted=True)

print(json.dumps(dict(pid=os.getpid(), **result)))
"""


def test_order_mutations_resume_after_normal_process_exit_without_token(tmp_path):
    src = Path(__file__).resolve().parents[1] / 'src'
    orders_root, dim_root = tmp_path / 'orders', tmp_path / 'customer-history'

    def run(phase):
        # Wait for a clean exit before starting a fresh isolated interpreter.
        proc = subprocess.run(
            [sys.executable, '-I', '-B', '-c', _RUN, str(src), phase, str(orders_root), str(dim_root)],
            stdin=subprocess.DEVNULL, text=True, capture_output=True, cwd=tmp_path,
            env={'LANG': 'C.UTF-8'}, timeout=15,
        )
        assert proc.returncode == 0, proc.stderr
        return json.loads(proc.stdout)

    first = run('confirm')
    target = dict(key='fixture-order-before', customer_id='fixture-customer',
                  paid_at='2500-01-01T00:00:00.000002Z', data_origin='simulated_change')
    control = dict(key='fixture-order-boundary', customer_id='fixture-customer',
                   paid_at='2500-01-01T00:00:00.000001Z', data_origin='replay')
    corrected = dict(position=3, applied=3, rows=[target, control],
                     tiers=[[target['key'], 'fixture-tier-b'], [control['key'], 'fixture-tier-b']])
    assert first['corrected'] == corrected
    second = run('resume')
    assert len({os.getpid(), first['pid'], second.pop('pid')}) == 3
    assert second == dict(previous=corrected, final=dict(position=4, applied=4, rows=[control],
                          tiers=[[control['key'], 'fixture-tier-b']]),
                          operations=[[1, 'INSERT'], [3, 'UPDATE'], [4, 'DELETE']], exhausted=True)

    # Independently reopen the child-selected state and check the complete surviving result.
    orders = OfflineCDC.reopen_local(orders_root)
    dim = OfflineCDC.reopen_local(dim_root)
    assert orders.checkpoint == orders.applied_count == 4
    assert orders.rows('orders') == [control]
    assert join_confirmed_paid_order_tiers(orders, dim) == ((control['key'], 'fixture-tier-b'),)
