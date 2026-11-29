"""Apply the v19 grain-uniqueness gate before a candidate proceeds to further checks."""
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal, TypeVar


_GrainKeys = tuple[tuple[str, ...], ...]
_T = TypeVar("_T")


@dataclass(frozen=True)
class FailedMartCandidate:
    status: Literal["failed_candidate"]
    reason: Literal["duplicate_grain_key"]


def gate_candidate_grain(keys: _GrainKeys, *, on_unique: Callable[[_GrainKeys], _T]) -> FailedMartCandidate | _T:
    """Reject duplicate canonical grain/dimension keys without dispatching onward.

    The caller supplies keys already extracted from one synthetic candidate.
    Passing this gate is not a complete check result or publication permission.
    """
    # Do not include candidate keys in diagnostics; downstream gates own publication.
    if len(set(keys)) != len(keys):
        return FailedMartCandidate("failed_candidate", "duplicate_grain_key")
    return on_unique(keys)
