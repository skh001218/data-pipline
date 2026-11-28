"""Classify one declared identity edge with test-supplied equivalence only."""
from collections.abc import Callable, Hashable
from dataclasses import dataclass, field
from typing import Literal

from .validator import validate


# Preserve the exact canonical YAML mapping; this does not implement the named rule.
_EDGE = {'app_events.user_id ~ customers.customer_id  (normalize': 'sha256_salted)'}
_RowStatus = Literal['matched', 'unmatched']


@dataclass(frozen=True)
class SyntheticIdentityLinkResult:
    status: str
    row_statuses: tuple[_RowStatus, ...] = ()
    matched: int | None = None
    unmatched: int | None = None
    link_rate: None = field(default=None, init=False)
    rate_reason: Literal['denominator_unconfirmed'] = field(default='denominator_unconfirmed', init=False)
    execution_ready: Literal[False] = field(default=False, init=False)


def classify_synthetic_identity_link(
    config: dict, left: tuple[str, ...], right: tuple[str, ...], *,
    test_normalizer: Callable[[str], Hashable] | None = None,
) -> SyntheticIdentityLinkResult:
    """Return statuses in fixture-left order and counts, never raw or normalized keys."""
    if validate(config) or config.get('identity_links') != [_EDGE]:
        return SyntheticIdentityLinkResult('identity_link_unconfirmed')
    if test_normalizer is None:
        return SyntheticIdentityLinkResult('normalization_unconfirmed')
    if any(type(key) is not str or not key for side in (left, right) for key in side):
        return SyntheticIdentityLinkResult('identity_key_unconfirmed')

    # The same fixture rule is used for both sides. Never resolve ambiguous targets.
    targets: set[Hashable] = set()
    statuses: list[_RowStatus] = []
    try:
        for key in right:
            token = test_normalizer(key)
            if token is None:
                return SyntheticIdentityLinkResult('normalization_unconfirmed')
            if token in targets:
                return SyntheticIdentityLinkResult('multiple_identity_matches')
            targets.add(token)
        for key in left:
            token = test_normalizer(key)
            if token is None:
                return SyntheticIdentityLinkResult('normalization_unconfirmed')
            statuses.append('matched' if token in targets else 'unmatched')
    except Exception:
        # Fixture callbacks may include input material in exception messages; never return it.
        return SyntheticIdentityLinkResult('normalization_unconfirmed')
    return SyntheticIdentityLinkResult('classified_synthetic', tuple(statuses),
                                       statuses.count('matched'), statuses.count('unmatched'))
