"""Check unordered reach for already assigned synthetic session keys."""

from dataclasses import dataclass


@dataclass(frozen=True)
class SyntheticSessionReach:
    step_reached: dict[str, bool]

    @property
    def all_reached(self) -> bool:
        # Derive the legacy verdict from the very same per-action flags.
        return all(self.step_reached.values())


def summarize_synthetic_session_reach(
    events: tuple[tuple[str, str], ...], *, steps: tuple[str, ...],
) -> dict[str, SyntheticSessionReach]:
    """Return each observed session's flags for the requested action names."""
    if not steps or any(type(step) is not str or not step for step in steps):
        raise ValueError('synthetic_reach_steps_required')
    required = frozenset(steps)
    if len(required) != len(steps):
        raise ValueError('duplicate_synthetic_reach_step')

    # Same per-session existence rule as the fixed dbt BOOL_OR flags, but using
    # provided normalized action names. No remapping or session construction.
    reached: dict[str, set[str]] = {}
    for session_key, action in events:
        if type(session_key) is not str or not session_key or type(action) is not str or not action:
            raise ValueError('synthetic_session_action_required')
        actions = reached.setdefault(session_key, set())
        if action in required:
            actions.add(action)
    names = sorted(required)
    return {session: SyntheticSessionReach({name: name in reached[session] for name in names})
            for session in sorted(reached)}


def assess_synthetic_session_reach(
    events: tuple[tuple[str, str], ...], *, steps: tuple[str, ...],
) -> dict[str, bool]:
    """Preserve the original all-steps bool API for each observed session."""
    details = summarize_synthetic_session_reach(events, steps=steps)
    return {session: result.all_reached for session, result in details.items()}
