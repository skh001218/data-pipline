"""Calculate local unordered reach from preassigned synthetic session keys."""
from collections.abc import Iterable
from dataclasses import dataclass


@dataclass(frozen=True)
class SyntheticSessionReach:
    session_key: str
    view: bool
    cart: bool
    order_paid: bool


_STEPS = frozenset({'view', 'cart', 'order_paid'})


def calculate_synthetic_session_reach(
    events: Iterable[tuple[str, str]],
) -> tuple[SyntheticSessionReach, ...]:
    """Return one row per explicit session key in key order, with no sessionization."""
    reach_by_session: dict[str, set[str]] = {}
    for session_key, action in events:
        if not isinstance(session_key, str) or not session_key:
            raise ValueError('synthetic_session_key_required')
        # Record existence only within this key; repeat events don't add another row.
        reached = reach_by_session.setdefault(session_key, set())
        if action in _STEPS:
            reached.add(action)

    return tuple(
        SyntheticSessionReach(key, 'view' in reached, 'cart' in reached, 'order_paid' in reached)
        for key, reached in sorted(reach_by_session.items())
    )
