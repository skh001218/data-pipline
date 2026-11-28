"""Preview declared v19 marts and render supported synthetic SQL without execution."""

from collections import deque
from dataclasses import asdict

from . import daily_aggregate, object_rank
from .fanout import Step, decide_fanout, relationship_endpoints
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


def _declared_traversal(relationships, tables, source, target):
    # Treat either direction as a competing traversal; arrows prove no multiplicity.
    graph: dict[str, list[tuple[str, Step]]] = {table: [] for table in tables}
    for index, declaration in enumerate(relationships):
        endpoints = relationship_endpoints(declaration)
        if endpoints is None:
            return (), 'declared_join_endpoint_unconfirmed'
        left, right = endpoints
        origin, destination = left.split('.')[0], right.split('.')[0]
        if origin not in graph or destination not in graph:
            return (), 'declared_join_endpoint_unconfirmed'
        if origin != destination:
            graph[origin].append((destination, Step(index, left, right)))
            graph[destination].append((origin, Step(index, right, left)))

    def find_without(excluded=None):
        # Breadth-first reachability records at most one predecessor per table.
        parents: dict[str, tuple[str, Step] | None] = {source: None}
        queue = deque([source])
        while queue and target not in parents:
            current = queue.popleft()
            for neighbor, step in graph[current]:
                if step.relationship_index != excluded and neighbor not in parents:
                    parents[neighbor] = (current, step)
                    queue.append(neighbor)
        path = []
        cursor = target
        while (parent := parents.get(cursor)) is not None:
            cursor, step = parent
            path.append(step)
        return tuple(reversed(path))

    path = find_without()
    if not path:
        return (), 'declared_join_path_missing'
    # Any different simple route omits an edge of this route. Check that before display.
    if any(find_without(step.relationship_index) for step in path):
        return (), 'declared_join_path_ambiguous'
    return path, None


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
        if mart['op'] == 'rank' and identity is not None:
            # Only the existing generator may admit the fixed no-join fixture binding.
            try:
                rank = object_rank.generate_object_rank(config, mart['name'])
            except ValueError:
                continue
            if (rank.name != mart['name'] or rank.definition_identity != identity
                    or rank.dialect != 'sqlite' or rank.execution_ready is not False
                    or rank.params != (mart['top_n'],)):
                entry['unresolved'] = [{'path': path, 'reason': 'generated_definition_mismatch'}]
                continue
            # Preserve runtime evidence gaps even when the fixture SQL can be shown.
            entry.update(status='rank_preview', generated_sql=rank.sql,
                         generated_sql_params=list(rank.params), generated_sql_dialect=rank.dialect,
                         generated_sql_scope='synthetic_only', unresolved=[
                             item for item in validation['unresolved']
                             if item['path'].startswith(path + '.')])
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
            # This output field represents one common traversal, not per-measure guesses.
            anchors = {tuple(measure['source_tables']) for measure in measures}
            if (identity is not None and len(dims) == 1 and len(dim_tables) == 1
                    and len(anchors) == 1 and len(next(iter(anchors))) == 1):
                (source,) = next(iter(anchors))
                (target,) = dim_tables
                if source != target:
                    relationships = config.get('relationships', [])
                    steps, hold = _declared_traversal(relationships, config['tables'], source, target)
                    if hold is not None:
                        unresolved.append({'path': f'{path}.by[0]', 'reason': hold})
                    else:
                        # Supply no data evidence, including for the declared event-time edge.
                        decision = decide_fanout(relationships, steps, measure_table=source,
                                                 target_table=target, measure_side_proven=True,
                                                 path_resolved_unique=True)
                        entry.update(join_path=[{'from': step.from_endpoint, 'to': step.to_endpoint}
                                                for step in steps], join_path_scope='declared_only',
                                     join_data_check=asdict(decision))
        # Only the existing daily generator determines its fixture's supported shape.
        # Rendering never invokes the candidate runner: data checks remain pending.
        if identity is None or dims or mart['grains'] != ['day']:
            continue
        try:
            model = daily_aggregate.generate_daily_aggregate(config, mart['name'])
        except ValueError:
            continue
        if (model.name != mart['name'] or model.definition_identity != identity
                or model.dialect != 'sqlite' or model.execution_ready is not False):
            unresolved.append({'path': path, 'reason': 'generated_definition_mismatch'})
            continue
        entry.update(generated_sql=model.sql, generated_sql_dialect=model.dialect,
                     generated_sql_scope='synthetic_only')
    return result
