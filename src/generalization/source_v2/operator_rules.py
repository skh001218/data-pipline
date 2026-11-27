"""Independent, partial §18.6.1–4 field rules; never import the parent validator.

Errors establish confirmed field conflicts. `unspecified` records recognized
options whose payload this helper cannot validate. An empty errors list is NOT
full schema/semantic validation. No normalization, defaults, SQL or I/O occurs.
"""
from collections.abc import Mapping

PLAN_REF = '236973d859940bbbcfe68c6a7ba8fd52eb3c81dc'
COMMON = frozenset({'grains', 'by', 'filter', 'period', 'as_of'})
REQUIRED = {
    'aggregate': ('measures', 'grains'),
    'ratio': ('numerator', 'denominator', 'grains'),
    'rank': ('measure', 'by', 'top_n'),
    'sequence': ('steps', 'within', 'mode'),
    'recurrence': ('start', 'again', 'within_days'),
    'window': ('measure', 'grains', 'function'),
}
# `within` has distinct meanings for rank and sequence. cohort_grain is
# established by §18.5 canonical YAML, but is not required by §18.6.2.
SPECIFIC = {
    'aggregate': frozenset({'measures'}),
    'ratio': frozenset({'numerator', 'denominator'}),
    'rank': frozenset({'measure', 'top_n', 'within'}),
    'sequence': frozenset({'steps', 'within', 'mode'}),
    'recurrence': frozenset({'start', 'again', 'within_days', 'cohort_grain'}),
    'window': frozenset({'measure', 'function'}),
}
ALL_SPECIFIC = frozenset().union(*SPECIFIC.values())
RECOGNIZED = COMMON | ALL_SPECIFIC | {'name', 'op'}


def check_mart(mart, path='marts[0]'):
    """Return errors, unspecified notices and recognized top-level fields.

    Required means key presence only. Parent schema owns types/nonempty values;
    opaque values accepted here do not imply a valid executable configuration.
    Envelope `name` requirement belongs to the parent schema as well.
    """
    result = {'errors': [], 'unspecified': [], 'recognized_fields': []}

    def error(field_path, code):
        result['errors'].append({'path': field_path, 'code': code})

    def unspecified(field_path, reason):
        result['unspecified'].append({'path': field_path, 'reason': reason})

    if not isinstance(mart, Mapping):
        error(path, 'expected_mapping')
        return result
    # Sorting string fields makes diagnostics stable without altering the input.
    result['recognized_fields'] = sorted(key for key in mart if key in RECOGNIZED)
    for key in mart:
        if key not in RECOGNIZED:
            error(f'{path}.{key}', 'unknown_field')
    if 'op' not in mart:
        error(f'{path}.op', 'required')
        return result
    op = mart['op']
    if not isinstance(op, str) or op not in REQUIRED:
        error(f'{path}.op', 'unknown_operator')
        return result
    for key in REQUIRED[op]:
        if key not in mart:
            error(f'{path}.{key}', 'required')
    for key in mart:
        if key in ALL_SPECIFIC and key not in SPECIFIC[op]:
            error(f'{path}.{key}', 'exclusive')

    if op == 'ratio':
        for key in ('numerator', 'denominator'):
            if key in mart:
                unspecified(f'{path}.{key}', 'Ratio payload shape is not established.')
    if op == 'window' and 'function' in mart:
        unspecified(f'{path}.function',
                    'Function meanings are documented; wire grammar and parameters are unspecified.')
    if op == 'rank' and 'within' in mart:
        unspecified(f'{path}.within', 'Rank partition option recognized; payload shape unspecified.')
    if op == 'sequence':
        if 'mode' in mart and mart['mode'] not in ('ordered', 'reach'):
            error(f'{path}.mode', 'unsupported_value')
        if 'within' in mart:
            scope = mart['within']
            if isinstance(scope, Mapping):
                # Presence determines field exclusion. Do not interpret session
                # values as booleans or invent session-only/day-forbidden rules.
                if 'session' in scope and 'actor' in scope:
                    error(f'{path}.within.actor', 'mutually_exclusive')
                    error(f'{path}.within.session', 'mutually_exclusive')
                if 'actor' in scope and 'days' not in scope:
                    error(f'{path}.within.days', 'required')
                if 'session' in scope:
                    unspecified(f'{path}.within.session', 'Session wire representation is unspecified.')
                if 'actor' not in scope and 'session' not in scope:
                    unspecified(f'{path}.within', 'No confirmed actor scope; do not infer scope syntax.')
                for key in scope:
                    if key not in ('actor', 'session', 'days'):
                        unspecified(f'{path}.within.{key}', 'Nested scope option is unspecified.')
            else:
                unspecified(f'{path}.within', 'Only canonical actor:true plus days shape is confirmed.')
    return result


def check_marts(marts, path='marts'):
    """Check an already-parsed list; retain each original index in diagnostics."""
    if not isinstance(marts, list):
        return {'errors': [{'path': path, 'code': 'expected_list'}],
                'unspecified': [], 'marts': []}
    reports = [check_mart(mart, f'{path}[{index}]') for index, mart in enumerate(marts)]
    return {'errors': [item for report in reports for item in report['errors']],
            'unspecified': [item for report in reports for item in report['unspecified']],
            'marts': reports}
