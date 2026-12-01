"""Internal execution evidence at an offline mart's return boundary."""
from contextlib import contextmanager
from contextvars import ContextVar

from .mart_candidate_gate import FailedMartCandidate, gate_candidate_grain


_checks_run = ContextVar('configured_mart_checks_run', default=None)


@contextmanager
def collect_checks():
    """Keep evidence local to one execution, including nested mart calls."""
    seen: set[str] = set()
    token = _checks_run.set(seen)
    try:
        yield seen
    finally:
        _checks_run.reset(token)


def check_return(keys, required: tuple[str, ...], seen: set[str]) -> tuple[str, ...]:
    """Require unique final result keys and evidence of every selected check."""
    verdict = gate_candidate_grain(keys, on_unique=lambda _: True)
    if isinstance(verdict, FailedMartCandidate):
        raise ValueError(verdict.reason)
    if verdict is not True:
        raise ValueError('mandatory_mart_check_missing: grain_uniqueness')
    missing = tuple(check for check in required if check not in seen)
    if missing:
        raise ValueError('mandatory_mart_check_missing: ' + ','.join(missing))
    return ('grain_uniqueness', *required)


def require_check(name: str, passed: bool, reason: str) -> None:
    """Record a check only after its actual predicate succeeds."""
    if passed is not True:
        raise ValueError(reason)
    checks = _checks_run.get()
    if checks is not None:
        checks.add(name)
