"""Pure, offline §18.8 structural fan-out decision; no config/parser integration.

Evidence is supplied by a trusted internal resolver/checker, not discovered here.
A relationship arrow alone proves neither cardinality nor a measure's anchor.
`safe` says only that this resolved traversal has structural fan-out evidence;
it says nothing about aggregate additivity, missing-row handling or publication.
"""
from dataclasses import dataclass
import re
from typing import Optional, Tuple


@dataclass(frozen=True)
class EdgeEvidence:
    # Cardinality is relative to the DECLARED arrow, even on reverse traversal.
    cardinality: Optional[str] = None  # many_to_one, one_to_many, one_to_one, many_to_many
    key_verified: bool = False  # applicable join-key uniqueness proof, not FK existence
    # Explicitly attests applicability, including current/as-of selection when needed.
    scd2_match: str = 'unknown'  # not_applicable or exactly_one; everything else unresolved
    grain_relation: str = 'unknown'  # cross_grain or same_grain (relative to the measure)
    input_form: str = 'unknown'  # raw or preaggregated
    # For an expanding edge, both sides must ALREADY be aggregated at own grain,
    # and the resulting common-key join must be unique on BOTH sides.
    both_sides_own_grain: bool = False
    both_sides_common_key_unique: bool = False
    common_key_endpoints: Optional[Tuple[str, str]] = None  # traversal order


@dataclass(frozen=True)
class Step:
    relationship_index: int
    from_endpoint: str
    to_endpoint: str
    evidence: EdgeEvidence = EdgeEvidence()


@dataclass(frozen=True)
class Decision:
    status: str  # safe, reject, unknown
    reasons: Tuple[str, ...]


_REF = r'[^\s.]+\.[^\s.]+'
_RELATIONSHIP = re.compile(rf'\s*({_REF})\s*->\s*({_REF})\s*')


def relationship_endpoints(declaration: str) -> tuple[str, str] | None:
    """Parse declared endpoints without interpreting the arrow as data evidence."""
    match = _RELATIONSHIP.fullmatch(declaration) if isinstance(declaration, str) else None
    return (match[1], match[2]) if match is not None else None


def decide_fanout(relationships, path, *, measure_table=None, target_table=None,
                  measure_side_proven=False, path_resolved_unique=False):
    """Inspect one measure and one explicitly resolved, ordered traversal.

    `relationships` is the unchanged sequence of declared arrow strings. `path`
    is a sequence of Step objects, or None when unresolved. The resolver must
    attest a unique choice and an exact measure-side table; no aliases, graph
    search, implicit paths, table-role or declared-primary-key inference occurs.
    Multiple measures/branches require separate caller-owned decisions.
    Missing/conflicting evidence yields unknown, never automatic aggregation.
    An empty path is deliberately unknown (this helper handles joins only).
    """
    def unknown(reason):
        return Decision('unknown', (reason,))

    if path_resolved_unique is not True or not path:
        return unknown('missing_or_ambiguous_resolved_path')
    if (measure_side_proven is not True or not isinstance(measure_table, str)
            or not measure_table or not isinstance(target_table, str) or not target_table):
        return unknown('missing_measure_side_or_target_proof')

    # Validate the COMPLETE path before using any edge evidence. Column names
    # must match exactly; table continuity permits different columns on a hop.
    resolved = []
    previous_table = measure_table
    for i, step in enumerate(path):
        if not isinstance(step, Step) or type(step.relationship_index) is not int:
            return unknown(f'path[{i}]:invalid_step')
        index = step.relationship_index
        if index < 0 or index >= len(relationships):
            return unknown(f'path[{i}]:undeclared_edge')
        declaration = relationships[index]
        endpoints = relationship_endpoints(declaration)
        if endpoints is None:
            return unknown(f'path[{i}]:unresolved_declaration')
        left, right = endpoints
        if left == right:
            return unknown(f'path[{i}]:ambiguous_direction')
        if (step.from_endpoint, step.to_endpoint) == (left, right):
            forward = True
        elif (step.from_endpoint, step.to_endpoint) == (right, left):
            forward = False
        else:
            return unknown(f'path[{i}]:endpoint_mismatch')
        source_table = step.from_endpoint.split('.')[0]
        destination_table = step.to_endpoint.split('.')[0]
        if source_table == destination_table:
            return unknown(f'path[{i}]:self_join_requires_alias_resolution')
        if source_table != previous_table:
            return unknown(f'path[{i}]:discontinuous_or_wrong_measure_side')
        previous_table = destination_table
        resolved.append((step, forward))
    if previous_table != target_table:
        return unknown('target_endpoint_mismatch')

    unresolved, rejected = [], []
    for i, (step, forward) in enumerate(resolved):
        evidence = step.evidence
        prefix = f'path[{i}]:'
        if not isinstance(evidence, EdgeEvidence):
            unresolved.append(prefix + 'missing_evidence')
            continue
        cardinality = evidence.cardinality
        if cardinality not in ('many_to_one', 'one_to_many', 'one_to_one', 'many_to_many'):
            unresolved.append(prefix + 'missing_cardinality_proof')
        if evidence.key_verified is not True:
            unresolved.append(prefix + 'missing_key_proof')
        if evidence.scd2_match not in ('not_applicable', 'exactly_one'):
            unresolved.append(prefix + 'unresolved_scd2_match')
        if cardinality == 'many_to_many':
            rejected.append(prefix + 'explicit_many_to_many_out_of_scope')
        expanding = ((forward and cardinality == 'one_to_many')
                     or (not forward and cardinality == 'many_to_one'))
        if not expanding:
            continue
        if evidence.input_form == 'raw' and evidence.grain_relation == 'cross_grain':
            rejected.append(prefix + 'raw_cross_grain_fanout')
        elif (evidence.input_form == 'preaggregated'
              and evidence.both_sides_own_grain is True
              and evidence.both_sides_common_key_unique is True
              and evidence.common_key_endpoints == (step.from_endpoint, step.to_endpoint)):
            # We never perform preaggregation or prescribe SQL; this only checks
            # supplied proof that the grain-preserving join already exists.
            pass
        else:
            unresolved.append(prefix + 'expansion_without_complete_preaggregation_proof')
    # Conservative whole-path verdict: an unresolved prerequisite cannot become
    # a proven rejection just because another edge has a local risk finding.
    if unresolved:
        return Decision('unknown', tuple(unresolved))
    if rejected:
        return Decision('reject', tuple(rejected))
    return Decision('safe', ('structural_fanout_only',))
