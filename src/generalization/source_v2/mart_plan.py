"""Preview declared v19 aggregate inputs; never compile SQL or authorize execution."""

from dataclasses import asdict

from .mart_identity import mart_definition_identities


def _measure(config, name, path):
    # The approved example explicitly binds this expression to order_items. A
    # literal match is a display rule, not an expression parser or a type proof.
    definition = config.get('definitions', {}).get(name)
    if (name == 'revenue' and 'order_items' in config['tables'] and definition == {
            'expr': 'order_items.quantity * order_items.unit_price', 'sign': 'net'}):
        return {'name': name, 'source_tables': ['order_items'], 'binding': 'declared'}, None
    # In particular, neither actors nor orders implies a source or an alias.
    return ({'name': name, 'source_tables': [], 'binding': 'unconfirmed'},
            {'path': path, 'reason': 'measure_binding_unconfirmed'})


def preview_marts(config, validation):
    """Use already validated declarations and leave all runtime questions open."""
    result = {**validation, 'execution_ready': False, 'plan_status': 'invalid_config',
              'declared_tables': [], 'marts': []}
    if not validation['configuration_valid']:
        return result
    result['plan_status'] = 'offline_preview'
    result['declared_tables'] = sorted(config['tables'])
    # Identity describes a declaration, even if its executable bindings are unresolved.
    try:
        identities = mart_definition_identities(config)
    except (TypeError, ValueError, RecursionError):
        identities = {}
    for i, mart in enumerate(config.get('marts', [])):
        path = f'marts[{i}]'
        entry = {'name': mart['name'], 'op': mart['op'], 'status': 'operator_not_planned',
                 'execution_ready': False, 'join_path': None, 'generated_sql': None}
        identity = identities.get(mart['name'])
        entry['definition_identity'] = asdict(identity) if identity is not None else None
        result['marts'].append(entry)
        if mart['op'] != 'aggregate':
            continue
        dims = mart.get('by', [])
        dim_tables = sorted({dim.split('.', 1)[0] for dim in dims
                             if '.' in dim and dim.split('.', 1)[0] in config['tables']})
        unresolved = [item for item in validation['unresolved']
                      if item['path'].startswith(path + '.')]
        measures = []
        for j, name in enumerate(mart['measures']):
            measure, issue = _measure(config, name, f'{path}.measures[{j}]')
            measures.append(measure)
            if issue:
                unresolved.append(issue)
        # The checks describe future evidence; they are not checks run by plan.
        entry.update(status='aggregate_preview', grains=mart['grains'], by=dims,
                     declared_dimension_tables=dim_tables, measures=measures,
                     checks_required=['read_only_and_source_metadata', 'declared_key_uniqueness',
                                      'measure_binding_and_types', 'grain_compatibility'],
                     unresolved=unresolved)
        if dims:
            entry['checks_required'].append('join_path_and_multiplicity')
    return result
