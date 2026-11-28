"""Exercise the generic check-to-rejection boundary without invoking a real publisher."""
from unittest.mock import Mock

from generalization.source_v2.mart_candidate_gate import FailedMartCandidate, gate_candidate_grain


def test_duplicate_grain_rejects_before_publication_handoff():
    # Two rows share a day and category; a different category is not a duplicate.
    keys = (("2026-01-01", "a"), ("2026-01-01", "b"), ("2026-01-01", "a"))
    prepublication_step = Mock(return_value="other_checks_still_required")

    result = gate_candidate_grain(keys, on_unique=prepublication_step)

    assert result == FailedMartCandidate(status="failed_candidate", reason="duplicate_grain_key")
    prepublication_step.assert_not_called()
    # Fix only the duplicate in the same fixture: the next gate is reachable, not bypassed.
    assert gate_candidate_grain(keys[:2], on_unique=prepublication_step) == "other_checks_still_required"
    prepublication_step.assert_called_once_with(keys[:2])
