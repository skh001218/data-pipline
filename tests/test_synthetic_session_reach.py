"""Verify unordered reach on explicitly assigned synthetic session keys."""
import pytest

from generalization.source_v2.session_reach import (
    calculate_synthetic_session_reach,
    summarize_synthetic_session_reach,
)


def test_unordered_reach_is_independent_and_session_local():
    # All rows belong to one synthetic actor; only the preassigned session keys are passed in.
    events = [
        ('actor-a', 'reverse', 'order_paid'),
        ('actor-a', 'reverse', 'cart'),
        ('actor-a', 'reverse', 'view'),
        ('actor-a', 'reverse', 'view'),
        ('actor-a', 'view-only', 'view'),
        ('actor-a', 'cart-only', 'cart'),
        ('actor-a', 'paid-only', 'order_paid'),
        ('actor-a', 'other-only', 'search'),
    ]
    expected = [
        ('cart-only', False, True, False),
        ('other-only', False, False, False),
        ('paid-only', False, False, True),
        ('reverse', True, True, True),
        ('view-only', True, False, False),
    ]
    for ordered in (events, reversed(events)):
        rows = calculate_synthetic_session_reach((key, action) for _, key, action in ordered)
        actual = [(row.session_key, row.view, row.cart, row.order_paid) for row in rows]
        print(f'session reach expected={expected}, actual={actual}')
        # Exact rows detect duplicates as well as accidental cross-session fill-in.
        assert actual == expected


def test_reach_does_not_invent_a_missing_session_key():
    # Legacy callers still ignore non-step actions, including an empty action.
    (row,) = calculate_synthetic_session_reach([('present', '')])
    assert (row.session_key, row.view, row.cart, row.order_paid) == ('present', False, False, False)
    # A row without a preassigned key cannot create a session or inherit another one.
    assert calculate_synthetic_session_reach([]) == ()
    with pytest.raises(ValueError, match='^synthetic_session_key_required$'):
        calculate_synthetic_session_reach([('present', 'view'), ('', 'order_paid')])


def test_requested_steps_are_independent_and_session_local():
    # Split sessions would reach all three requested stages only if combined.
    steps = ('search', 'wishlist', 'checkout')
    events = (
        ('whole', 'checkout'), ('split-a', 'search'), ('split-b', 'checkout'),
        ('whole', 'wishlist'), ('split-a', 'wishlist'), ('whole', 'search'),
        ('whole', 'search'), ('other', 'view'),
    )
    expected = {
        'other': {'checkout': False, 'search': False, 'wishlist': False},
        'split-a': {'checkout': False, 'search': True, 'wishlist': True},
        'split-b': {'checkout': True, 'search': False, 'wishlist': False},
        'whole': {'checkout': True, 'search': True, 'wishlist': True},
    }
    for rows, requested in ((events, steps), (events, steps[::-1]), (events[::-1], steps)):
        result = summarize_synthetic_session_reach(iter(rows), steps=requested)
        actual = {key: row.step_reached for key, row in result.items()}
        assert list(result) == list(expected)
        assert actual == expected
        assert {key: row.all_reached for key, row in result.items()} == {
            'other': False, 'split-a': False, 'split-b': False, 'whole': True,
        }
    print(f'requested stages: expected={expected}; actual={actual}')


def test_requested_steps_reject_empty_or_duplicate_names():
    # A malformed declaration cannot silently change the requested stages.
    for steps, reason in (((), 'synthetic_reach_steps_required'),
                          (('search', 'search'), 'duplicate_synthetic_reach_step')):
        with pytest.raises(ValueError, match=f'^{reason}$'):
            summarize_synthetic_session_reach([], steps=steps)
    with pytest.raises(ValueError, match='^synthetic_session_action_required$'):
        summarize_synthetic_session_reach([('session', '')], steps=('search',))
