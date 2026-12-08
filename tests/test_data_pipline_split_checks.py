"""In-memory checks for the Data-Pipline split contract."""

from pathlib import Path
import runpy
import unittest

CHECKS = runpy.run_path(str(
    Path(__file__).resolve().parents[1]
    / "examples/i1-retail/slack-overlay/data-pipline-split/split_checks.py"
))
TARGET = CHECKS["TARGET"]
SHARED = CHECKS["SHARED"]
DEDICATED = CHECKS["DEDICATED"]
QUEUES = CHECKS["QUEUES"]
CONTROLS = CHECKS["CONTROLS"]
Topology = CHECKS["Topology"]
topology_matches = CHECKS["topology_matches"]
retirement_ready = CHECKS["retirement_ready"]

SIBLINGS = frozenset({"fixture-sibling-a", "fixture-sibling-b"})
BASELINE = SIBLINGS | {TARGET}


def observation(rosters, receivers=()):
    return {
        "rosters": rosters,
        "writers": tuple((profile, role) for role, profiles in rosters.items() for profile in profiles),
        "receivers": receivers,
        "phase_current": True,
        "retirement_verified": True,
        "dispatch_verified": bool(receivers),
    }


class SplitChecksTest(unittest.TestCase):
    def setUp(self):
        self.baseline = observation({SHARED: BASELINE}, (SHARED,))
        self.empty = observation({})
        self.excluded = observation({SHARED: SIBLINGS})
        self.split = observation({SHARED: SIBLINGS, DEDICATED: frozenset({TARGET})}, (DEDICATED,))
        self.queues = {name: 0 for name in QUEUES}

    def test_forward_and_rollback_require_exact_topologies(self):
        phases = (
            (Topology.BASELINE, self.baseline),
            (Topology.EMPTY, self.empty),
            (Topology.SHARED_ONLY, self.excluded),
            (Topology.SPLIT, self.split),
            (Topology.EMPTY, self.empty),
            (Topology.BASELINE, self.baseline),
        )
        for phase, report in phases:
            with self.subTest(phase=phase):
                self.assertTrue(topology_matches(phase, BASELINE, **report))
                for other in set(Topology) - {phase}:
                    self.assertFalse(topology_matches(other, BASELINE, **report))

    def test_missing_stale_or_duplicate_ownership_holds(self):
        for change in (
            {"phase_current": False},
            {"phase_current": 1},
            {"retirement_verified": False},
            {"dispatch_verified": False},
            {"writers": self.split["writers"][:-1]},
            {"writers": self.split["writers"] + ((TARGET, DEDICATED),)},
            {"writers": self.split["writers"][:-1] + ((TARGET, SHARED),)},
            {"receivers": ()},
            {"receivers": (SHARED, DEDICATED)},
        ):
            with self.subTest(field=change):
                self.assertFalse(topology_matches(Topology.SPLIT, BASELINE, **(self.split | change)))

    def test_vacancy_requires_positive_retirement_proof(self):
        for phase, report in ((Topology.EMPTY, self.empty), (Topology.SHARED_ONLY, self.excluded)):
            self.assertFalse(topology_matches(
                phase, BASELINE, **(report | {"retirement_verified": False})
            ))
        self.assertFalse(topology_matches(Topology.EMPTY, frozenset({TARGET}), **self.empty))

    def test_restored_baseline_requires_shared_dispatch_and_no_dedicated_receiver(self):
        for change in ({"dispatch_verified": False}, {"receivers": (DEDICATED,)},
                       {"receivers": (SHARED, DEDICATED)}):
            with self.subTest(field=change):
                self.assertFalse(topology_matches(
                    Topology.BASELINE, BASELINE, **(self.baseline | change)
                ))

    def test_retirement_requires_current_grant_and_all_roles(self):
        reports = {SHARED: self.queues, DEDICATED: self.queues}
        inputs = {
            "queues_by_role": reports,
            "controls": CONTROLS,
            "grant_current": True,
            "topology_verified": True,
        }
        self.assertTrue(retirement_ready(Topology.SPLIT, **inputs))
        self.assertTrue(retirement_ready(
            Topology.BASELINE, **(inputs | {"queues_by_role": {SHARED: self.queues}})
        ))
        for change in ({"grant_current": False}, {"topology_verified": False},
                       {"queues_by_role": {SHARED: self.queues}}):
            self.assertFalse(retirement_ready(Topology.SPLIT, **(inputs | change)))
        self.assertFalse(retirement_ready(Topology.EMPTY, **(inputs | {"queues_by_role": {}})))

    def test_each_missing_control_or_bad_queue_holds(self):
        for control in CONTROLS:
            with self.subTest(control=control):
                self.assertFalse(retirement_ready(
                    Topology.BASELINE, queues_by_role={SHARED: self.queues},
                    controls=CONTROLS - {control}, grant_current=True, topology_verified=True,
                ))
        for name in QUEUES:
            without_queue = {key: value for key, value in self.queues.items() if key != name}
            for queues in (without_queue, self.queues | {name: 1}, self.queues | {name: False}):
                with self.subTest(queue=name, reported=queues.get(name)):
                    self.assertFalse(retirement_ready(
                        Topology.BASELINE, queues_by_role={SHARED: queues},
                        controls=CONTROLS, grant_current=True, topology_verified=True,
                    ))


if __name__ == "__main__":
    unittest.main()
