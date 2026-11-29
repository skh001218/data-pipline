"""Calculate local unordered reach from preassigned synthetic session keys."""
from collections.abc import Iterable
from dataclasses import dataclass


@dataclass(frozen=True)
class SyntheticSessionReach:
    session_key: str
    view: bool
    cart: bool
    order_paid: bool


@dataclass(frozen=True)
class SyntheticSessionStepReach:
    step_reached: dict[str, bool]

    @property
    def all_reached(self) -> bool:
        # Derive the legacy verdict from the very same per-action flags.
        return all(self.step_reached.values())


_STEPS = frozenset({'view', 'cart', 'order_paid'})


def _collect_reached_actions(
    events: Iterable[tuple[str, str]], required: frozenset[str],
) -> dict[str, set[str]]:
    # Shared #193 existence rule: accumulate only requested actions under each explicit key.
    reached: dict[str, set[str]] = {}
    for session_key, action in events:
        if not isinstance(session_key, str) or not session_key:
            raise ValueError('synthetic_session_key_required')
        actions = reached.setdefault(session_key, set())
        if action in required:
            actions.add(action)
    return reached


def calculate_synthetic_session_reach(
    events: Iterable[tuple[str, str]],
) -> tuple[SyntheticSessionReach, ...]:
    """Return one row per explicit session key in key order, with no sessionization."""
    reach_by_session = _collect_reached_actions(events, _STEPS)
    return tuple(
        SyntheticSessionReach(key, 'view' in reached, 'cart' in reached, 'order_paid' in reached)
        for key, reached in sorted(reach_by_session.items())
    )


def _validate_reach_steps(steps: tuple[str, ...]) -> frozenset[str]:
    """Share the requested-step contract between Python and SQL generation."""
    if not steps or any(type(step) is not str or not step for step in steps):
        raise ValueError('synthetic_reach_steps_required')
    required = frozenset(steps)
    if len(required) != len(steps):
        raise ValueError('duplicate_synthetic_reach_step')
    return required


def summarize_synthetic_session_reach(
    events: Iterable[tuple[str, str]], *, steps: tuple[str, ...],
) -> dict[str, SyntheticSessionStepReach]:
    """Return each observed session's flags for the requested action names."""
    required = _validate_reach_steps(steps)

    def checked_events():
        # Keep #193's strict input contract on the opt-in path only.
        for session_key, action in events:
            if type(session_key) is not str or not session_key or type(action) is not str or not action:
                raise ValueError('synthetic_session_action_required')
            yield session_key, action

    reached = _collect_reached_actions(checked_events(), required)
    names = sorted(required)
    return {session: SyntheticSessionStepReach({name: name in reached[session] for name in names})
            for session in sorted(reached)}
