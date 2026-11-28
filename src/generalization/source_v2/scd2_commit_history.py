"""Project a synthetic dimension insert/update pair onto the commit-time axis."""
from dataclasses import dataclass, field
from typing import Literal


@dataclass(frozen=True)
class SyntheticDimensionChange:
    """Caller supplies a synthetic commit timestamp (UTC Unix microseconds)."""
    key: str
    op: str
    commit_us: int
    value: str


@dataclass(frozen=True)
class SyntheticDimensionVersion:
    key: str
    value: str
    valid_from_us: int
    valid_to_us: int | None

    @property
    def is_current(self) -> bool:
        # One open interval represents the current version.
        return self.valid_to_us is None


@dataclass(frozen=True)
class SyntheticCommitHistory:
    versions: tuple[SyntheticDimensionVersion, SyntheticDimensionVersion]
    validity_clock: Literal['commit_time'] = field(default='commit_time', init=False)
    event_clock: Literal['event_time'] = field(default='event_time', init=False)
    commit_time_is_event_time: Literal[False] = field(default=False, init=False)
    execution_ready: Literal[False] = field(default=False, init=False)


def build_commit_history(
    initial: SyntheticDimensionChange, update: SyntheticDimensionChange,
) -> SyntheticCommitHistory:
    """Close the old interval and open the new one at the observed commit."""
    # No delete, no unchanged update, no cross-key match and no inferred time.
    if (initial.op != 'INSERT' or update.op != 'UPDATE' or not initial.key
            or initial.key != update.key or initial.value == update.value):
        raise ValueError('unsupported_dimension_transition')
    for change in (initial, update):
        if type(change.commit_us) is not int or not -(2**63) <= change.commit_us < 2**63:
            raise ValueError('commit_time_unconfirmed')
    if initial.commit_us >= update.commit_us:
        raise ValueError('commit_order_unconfirmed')
    return SyntheticCommitHistory((
        SyntheticDimensionVersion(initial.key, initial.value, initial.commit_us, update.commit_us),
        SyntheticDimensionVersion(update.key, update.value, update.commit_us, None),
    ))
