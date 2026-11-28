"""Check only the declared edge with a test-only normalizer; never expose keys."""
from dataclasses import asdict

from generalization.cli import _load
from generalization.source_v2.identity_link import classify_synthetic_identity_link
from test_elp_source_validate import _example


def test_canonical_identity_link_classifies_without_inventing_a_rate():
    config = _load(_example())
    calls = []
    one, two = object(), object()

    def fixture_normalizer(value):
        # Known synthetic equivalences only; neither a hashing algorithm nor a wire policy.
        calls.append(value)
        return {'fixture-A': one, 'fixture-alias': one, 'fixture-B': two}[value]

    left, right = ('fixture-A', 'fixture-B'), ('fixture-alias',)
    hold = classify_synthetic_identity_link(config, left, right)
    assert hold.status == 'normalization_unconfirmed' and not calls
    got = classify_synthetic_identity_link(config, left, right, test_normalizer=fixture_normalizer)
    assert calls == [*right, *left]
    assert asdict(got) == {'status': 'classified_synthetic', 'row_statuses': ('matched', 'unmatched'),
                          'matched': 1, 'unmatched': 1, 'link_rate': None,
                          'rate_reason': 'denominator_unconfirmed', 'execution_ready': False}

    # Ambiguity refuses the entire result before exposing even partial matches.
    refused = classify_synthetic_identity_link(config, left, right * 2, test_normalizer=fixture_normalizer)
    assert refused.status == 'multiple_identity_matches' and not refused.row_statuses
    assert refused.matched is refused.unmatched is refused.link_rate is None
    def failed_normalizer(_):
        raise ValueError('do-not-expose-fixture-payload')

    hold = classify_synthetic_identity_link(config, left, right, test_normalizer=failed_normalizer)
    assert hold.status == 'normalization_unconfirmed' and not hold.row_statuses
    assert 'do-not-expose-fixture-payload' not in repr(hold)

    config['identity_links'][0][next(iter(config['identity_links'][0]))] = 'another_rule)'
    calls.clear()
    hold = classify_synthetic_identity_link(config, left, right, test_normalizer=fixture_normalizer)
    assert hold.status == 'identity_link_unconfirmed' and not calls
