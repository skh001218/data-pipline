"""Exercise only the standalone synthetic producer and serialized resume boundary."""
from collections import Counter
import json

import pytest

from generalization.synthetic_source_replay import build_synthetic_replay, replay_after


def test_order_speed_and_distinct_origins():
    plan = build_synthetic_replay(T0_us=100, num=2, den=1)
    events = replay_after(plan)
    assert [e['due_us'] for e in events] == [100, 100, 102, 103, 104, 105]
    assert [(e['op'], e['key'], e['value']) for e in events] == [
        ('INSERT', 'fixture-order', 'paid'), ('INSERT', 'fixture-customer', 'fixture-tier-a'),
        ('UPDATE', 'fixture-order', 'cancelled'), ('UPDATE', 'fixture-customer', 'fixture-tier-b'),
        ('INSERT', 'fixture-delete-target', 'fixture-value'), ('DELETE', 'fixture-delete-target', None),
    ]
    assert [e['data_origin'] for e in events] == ['replay'] * 2 + ['simulated_change'] * 4
    # Independent reduction proves the synthetic changes do not invent a real C-invoice relation.
    state = {}
    for row in events:
        if row['op'] == 'DELETE':
            del state[row['key']]
        else:
            assert (row['key'] in state) is (row['op'] == 'UPDATE')
            state[row['key']] = row['value']
    assert state == {'fixture-order': 'cancelled', 'fixture-customer': 'fixture-tier-b'}


def test_fresh_plan_resumes_strictly_after_serialized_ack():
    args = dict(T0_us=100, num=2, den=1)
    plan = build_synthetic_replay(**args)
    first = replay_after(plan)[:1]  # Interrupt between two receipts at the same scheduled time.
    saved = json.loads(json.dumps(first[-1]['checkpoint']))
    remainder = replay_after(build_synthetic_replay(**args), saved)
    counts = Counter(row['seq'] for row in first + remainder)
    assert counts == {1: 1, 2: 1, 3: 1, 4: 1, 5: 1, 6: 1}
    assert replay_after(plan, remainder[-1]['checkpoint']) == ()
    with pytest.raises(ValueError, match='^replay_checkpoint_mismatch$'):
        replay_after(build_synthetic_replay(T0_us=101, num=2, den=1), saved)
    for bad_seq in (True, -1, 7):
        with pytest.raises(ValueError, match='^replay_checkpoint_mismatch$'):
            replay_after(plan, dict(saved, seq=bad_seq))
