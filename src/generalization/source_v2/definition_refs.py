"""Pure missing-definition check; call only after structural validation.

This is an independent helper for parent-owned integration. It does not validate
operators, definition bodies, aliases, source metadata, or ratio operand syntax.
"""


def missing_definition_references(config):
    """Return keyed errors for proven literal business-definition references.

    Input must have structurally valid mappings/lists and string measure names.
    An empty result proves only absence of the narrow missing-reference errors.
    """
    errors = []
    definitions = config.get('definitions', {})
    for i, mart in enumerate(config.get('marts', [])):
        # Reuse the existing literal check without broadening its vocabulary.
        # In particular, orders is not silently mapped to order_count.
        for j, measure in enumerate(mart.get('measures', [])):
            if measure in ('revenue', 'order_count') and measure not in definitions:
                errors.append({'path': f'marts[{i}].measures[{j}]',
                               'reason': 'required business definition missing'})
        # Section 18.6.2 calls rank/window's singular slot a measure. Apply
        # only the same two literal definition names already proven in 18.5.
        if mart.get('op') in ('rank', 'window'):
            measure = mart.get('measure')
            if measure in ('revenue', 'order_count') and measure not in definitions:
                errors.append({'path': f'marts[{i}].measure',
                               'reason': 'required business definition missing'})
        # Ratio's numerator/denominator are aggregates in the prose, with no
        # name-vs-expression grammar. Do not recursively guess references.
    return errors
