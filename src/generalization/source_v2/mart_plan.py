"""Preview v19 declarations and supported synthetic SQL without authorizing execution."""
from .actor_sequence import generate_actor_sequence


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
    for i, mart in enumerate(config.get('marts', [])):
        path = f'marts[{i}]'
        entry = {'name': mart['name'], 'op': mart['op'], 'status': 'operator_not_planned',
                 'execution_ready': False, 'join_path': None, 'generated_sql': None}
        result['marts'].append(entry)
        if mart['op'] == 'sequence':
            # Let the existing generator decide which declarations it can render.
            try:
                model = generate_actor_sequence(config, mart['name'])
            except ValueError:
                # Leave unsupported sequence entries unplanned and do not expose exception text.
                continue
            entry.update(status='synthetic_sequence_preview', generated_sql=model.sql,
                         clock_scope=model.clock_scope, exact_window_boundary=model.exact_window_boundary)
            continue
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
