"""Verify unordered reach on explicitly assigned synthetic session keys."""
import pytest

from generalization.source_v2.session_reach import calculate_synthetic_session_reach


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
    # A row without a preassigned key cannot create a session or inherit another one.
    assert calculate_synthetic_session_reach([]) == ()
    with pytest.raises(ValueError, match='^synthetic_session_key_required$'):
        calculate_synthetic_session_reach([('present', 'view'), ('', 'order_paid')])
