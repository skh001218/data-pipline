"""Prove session reach without mapping production actions or sessionizing events."""
import pytest

from generalization.cli import _load
from generalization.source_v2.session_reach import (
    assess_synthetic_session_reach,
    summarize_synthetic_session_reach,
)
from test_elp_source_validate import _example


def test_session_reach_ignores_step_order_but_keeps_sessions_separate():
    # Reuse action names from the approved example, not its actor/time semantics.
    config = _load(_example())
    (sequence,) = [mart for mart in config['marts'] if mart['op'] == 'sequence']
    steps = tuple(sequence['steps'])
    assert steps == ('view', 'cart', 'order_paid')
    # The two split sessions have all steps only when wrongly combined. A legacy
    # purchase row is deliberately not treated as the v19 order_paid event.
    events = (
        ('whole', 'order_paid'), ('split-a', 'view'), ('split-b', 'order_paid'),
        ('whole', 'cart'), ('split-a', 'cart'), ('split-a', 'purchase'),
        ('whole', 'view'), ('whole', 'view'),
    )
    expected = {'whole': True, 'split-a': False, 'split-b': False}
    assert assess_synthetic_session_reach(events, steps=steps) == expected
    assert assess_synthetic_session_reach(events, steps=steps[::-1]) == expected
    assert assess_synthetic_session_reach(events[::-1], steps=steps) == expected
    # Compare by action name, without relying on the order used by the caller.
    expected_steps = {
        'whole': {'view': True, 'cart': True, 'order_paid': True},
        'split-a': {'view': True, 'cart': True, 'order_paid': False},
        'split-b': {'view': False, 'cart': False, 'order_paid': True},
    }
    for input_rows, requested in ((events, steps), (events, steps[::-1]), (events[::-1], steps)):
        details = summarize_synthetic_session_reach(input_rows, steps=requested)
        assert {key: result.step_reached for key, result in details.items()} == expected_steps
        assert {key: result.all_reached for key, result in details.items()} == expected

    with pytest.raises(ValueError, match='^synthetic_session_action_required$'):
        assess_synthetic_session_reach(events + (('', 'view'),), steps=steps)
