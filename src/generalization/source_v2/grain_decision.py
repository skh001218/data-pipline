"""Pure, partial §18.6.3 decision; internal evidence, never YAML syntax.

No grain hierarchy is inferred. Callers must establish that complete fine
buckets align with and coarsen into target buckets (including calendar context).
A decision establishes only this grain rule, not executable config validity.
"""
from dataclasses import dataclass

PLAN_REF = '236973d859940bbbcfe68c6a7ba8fd52eb3c81dc'
KINDS = frozenset({'count', 'count_distinct', 'sum', 'avg', 'min', 'max', 'ratio'})


@dataclass(frozen=True)
class Decision:
    status: str  # allowed, refused, or unresolved; unresolved never authorizes reuse
    action: str | None
    reason: str


def decide_grain(*, kind=None, fine_grain=None, target_grain=None,
                 source=None, aligned=None, coarsening=None):
    """Decide using explicitly established facts only; no I/O or mutation.

    source is 'raw' or 'lower_aggregate'. Evidence flags are True/False/None
    (None means unestablished). Grain labels are opaque, nonempty strings;
    they provide context, never calendar proof. 'ratio' is the prose category,
    not an additional measure kind or a new configuration key. Recalculation
    means target-grain calculation from original rows; no values are computed.
    """
    if not isinstance(kind, str) or kind not in KINDS:
        return Decision('unresolved', None, 'measure_kind_not_established')
    if source not in ('raw', 'lower_aggregate'):
        return Decision('unresolved', None, 'source_not_established')
    if not isinstance(target_grain, str) or not target_grain.strip():
        return Decision('unresolved', None, 'target_grain_not_established')
    if source == 'raw':
        # Fine-bucket evidence is irrelevant when original rows are available.
        return Decision('allowed', 'recalculate_raw', 'calculate_at_target_grain')
    if kind in ('count_distinct', 'avg', 'ratio'):
        # Never sum or average lower-grain scalar outputs for these categories.
        return Decision('refused', 'recalculate_raw', 'original_rows_required')
    if kind in ('min', 'max'):
        # Listed kinds, but §18.6.3 does not establish their rollup semantics.
        return Decision('unresolved', None, 'min_max_rollup_unspecified')
    if not isinstance(fine_grain, str) or not fine_grain.strip():
        return Decision('unresolved', None, 'fine_grain_not_established')
    if any(flag is not None and type(flag) is not bool
           for flag in (aligned, coarsening)):
        return Decision('unresolved', None, 'invalid_evidence_type')
    if fine_grain == target_grain or aligned is False or coarsening is False:
        return Decision('refused', None, 'not_aligned_coarsening')
    if aligned is not True or coarsening is not True:
        return Decision('unresolved', None, 'aligned_coarsening_not_established')
    return Decision('allowed', 'sum', 'additive_aligned_coarsening')
