"""Verify the real replay-to-history call on an explicitly supplied commit clock."""
import pytest

from generalization.synthetic_replay_customer_history import build_replayed_customer_tier_history
from generalization.synthetic_source_replay import build_synthetic_replay, replay_after


def test_replayed_customer_tier_uses_only_explicit_commit_times():
    plan = build_synthetic_replay(T0_us=100, num=2, den=1)
    replay_rows = replay_after(plan)
    customer = [row for row in replay_rows if row['key'] == 'fixture-customer']
    assert [(row['seq'], row['due_us']) for row in customer] == [(2, 100), (4, 103)]
    history = build_replayed_customer_tier_history(plan, insert_commit_us=1000, update_commit_us=2000)
    assert [(row.key, row.value, row.valid_from_us, row.valid_to_us) for row in history.versions] == [
        ('fixture-customer', 'fixture-tier-a', 1000, 2000),
        ('fixture-customer', 'fixture-tier-b', 2000, None),
    ]

    # Independently select the active version immediately before and at the commit boundary.
    def tier_at(instant):
        return [row.value for row in history.versions if row.valid_from_us <= instant
                and (row.valid_to_us is None or instant < row.valid_to_us)]

    assert tier_at(1999) == ['fixture-tier-a']
    assert tier_at(2000) == ['fixture-tier-b']
    assert (history.validity_clock, history.event_clock, history.commit_time_is_event_time) == (
        'commit_time', 'event_time', False,
    )
    # A missing time on either operation is refusal, not a fallback to due_us or seq.
    for partial in ({'insert_commit_us': 1000}, {'update_commit_us': 2000}):
        with pytest.raises(ValueError, match='^commit_time_unconfirmed$'):
            build_replayed_customer_tier_history(plan, **partial)
    assert replay_after(plan) == replay_rows
    assert replay_after(plan, replay_rows[1]['checkpoint']) == replay_rows[2:]
    assert tier_at(1999) == ['fixture-tier-a'] and tier_at(2000) == ['fixture-tier-b']
