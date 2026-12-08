"""Pure split and rollback checks over observations from a trusted caller."""

from collections import Counter
from collections.abc import Mapping
from enum import Enum

TARGET = "data-pipline"
SHARED = "shared"
DEDICATED = "dedicated"

QUEUES = frozenset({
    "launch_regions", "reported_work", "adapter_queues", "startup_recovery",
    "authority_ledger", "api_runs", "native_producers", "cron", "hosted_and_mailbox",
    "completions", "completion_watchers", "external_producers",
})
CONTROLS = frozenset({
    "client_submission", "in_process_cron", "transport_ingress", "startup_and_reconnect",
    "external_cron", "api_and_native_producers", "out_of_process_triggers", "launch_authority",
    "cross_invocation", "rollout_exclusion", "no_user_message", "no_hermes_watcher",
    "transport_ownership",
})


class Topology(Enum):
    BASELINE = "baseline"
    EMPTY = "empty"
    SHARED_ONLY = "shared-only"
    SPLIT = "split"


def topology_matches(
    expected: Topology,
    baseline_profiles: frozenset[str],
    *,
    rosters: Mapping[str, frozenset[str]],
    writers: tuple[tuple[str, str], ...],
    receivers: tuple[str, ...],
    phase_current: bool,
    retirement_verified: bool,
    dispatch_verified: bool,
) -> bool:
    """Check exact role rosters, writer multiplicity and the target receiver.

    The caller binds each observation to the current manager phase and the
    answering process. Writer pairs are (profile, role), with duplicates retained.
    Dispatch means authenticated native receive readiness on the observed connection.
    """
    if (
        phase_current is not True
        or TARGET not in baseline_profiles
        or len(baseline_profiles) < 2
        or any(not isinstance(profile, str) or not profile for profile in baseline_profiles)
    ):
        return False

    siblings = baseline_profiles - {TARGET}
    layouts = {
        Topology.BASELINE: ({SHARED: baseline_profiles}, (SHARED,)),
        Topology.EMPTY: ({}, ()),
        Topology.SHARED_ONLY: ({SHARED: siblings}, ()),
        Topology.SPLIT: ({SHARED: siblings, DEDICATED: frozenset({TARGET})}, (DEDICATED,)),
    }
    if expected not in layouts:
        return False
    expected_rosters, expected_receivers = layouts[expected]
    expected_writers = Counter(
        (profile, role)
        for role, profiles in expected_rosters.items()
        for profile in profiles
    )
    return (
        rosters == expected_rosters
        and Counter(writers) == expected_writers
        and receivers == expected_receivers
        and (expected is Topology.BASELINE or retirement_verified is True)
        and (not expected_receivers or dispatch_verified is True)
    )


def retirement_ready(
    current: Topology,
    *,
    queues_by_role: Mapping[str, Mapping[str, int]],
    controls: frozenset[str],
    grant_current: bool,
    topology_verified: bool,
) -> bool:
    """Require every control and an exact zero-work report from each present role.

    The caller verifies that the action grant is unexpired and every report is
    fresh and belongs to the same phase, grant and manager-bound invocation.
    """
    roles = {
        Topology.BASELINE: {SHARED},
        Topology.SHARED_ONLY: {SHARED},
        Topology.SPLIT: {SHARED, DEDICATED},
    }
    return (
        grant_current is True
        and topology_verified is True
        and current in roles
        and controls == CONTROLS
        and queues_by_role.keys() == roles[current]
        and all(
            queues.keys() == QUEUES
            and all(type(count) is int and count == 0 for count in queues.values())
            for queues in queues_by_role.values()
        )
    )
