"""Preview v19 declarations and supported synthetic SQL without authorizing execution."""
from collections import deque
from dataclasses import asdict

from . import daily_aggregate, object_rank
from .actor_sequence import generate_actor_sequence
from .fanout import Step, relationship_endpoints
from .recurrence import generate_repurchase_preview
from .validator import canonical_config_sha256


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
    # Keep the parsed-content binding internal, separate from the CLI's raw-file digest.
    report = dict(validation) if isinstance(validation, dict) else {}
    claimed = report.pop('validated_config_sha256', None)
    result = {**report, 'execution_ready': False, 'plan_status': 'invalid_config',
              'declared_tables': [], 'marts': []}
    if report.get('configuration_valid') is False:
        return result
    # Refuse before traversing declarations or using diagnostics from another config.
    digest = canonical_config_sha256(config)
    if report.get('configuration_valid') is not True or digest is None or claimed != digest:
        return {'configuration_valid': False, 'execution_ready': False, 'plan_status': 'invalid_config',
                'declared_tables': [], 'marts': [], 'confirmed': [], 'unresolved': [],
                'errors': [{'path': '$', 'reason': 'validation_config_unbound'}]}
    result['plan_status'] = 'offline_preview'
    result['declared_tables'] = sorted(config['tables'])
    for i, mart in enumerate(config.get('marts', [])):
        path = f'marts[{i}]'
        entry = {'name': mart['name'], 'op': mart['op'], 'status': 'operator_not_planned',
                 'execution_ready': False, 'join_path': None, 'generated_sql': None}
        result['marts'].append(entry)
        # No current renderer applies these restrictions to SQL or to its checks.
        unsupported = [
            {'path': f'{path}.{field}', 'reason': f'mart_{field}_not_supported'}
            for field in ('period', 'filter') if field in mart
        ]
        if unsupported:
            entry['unresolved'] = unsupported
            continue
        if mart.get('by') and 'as_of' in mart:
            # Show the validated declaration, not a resolved join or a completed check.
            entry.update(as_of=mart['as_of'], checks_status='not_run',
                         checks_required=['as_of_join_evidence'],
                         unresolved=[{'path': f'{path}.as_of', 'reason': 'as_of_join_evidence_unconfirmed'}])
            if mart['op'] != 'aggregate':
                continue  # Keep unsupported operators unplanned and never render an unbound join.
        if mart['op'] == 'sequence':
            # Let the existing generator decide which declarations it can render.
            try:
                model = generate_actor_sequence(config, mart['name'])
            except ValueError:
                # Leave unsupported sequence entries unplanned and do not expose exception text.
                continue
            # Expose generated SQL as text only; planning does not run any of these queries.
            entry.update(status='synthetic_sequence_preview', generated_sql=model.sql,
                         stage_reach_sql=model.stage_reach_sql,
                         reach_check_name='ordered_stage_reach_nonincreasing',
                         reach_check_sql=model.reach_check_sql,
                         actor_grain_check_name='ordered_actor_grain_unique',
                         actor_grain_check_sql=model.actor_grain_check_sql,
                         clock_scope=model.clock_scope, exact_window_boundary=model.exact_window_boundary)
            continue
        if mart['op'] == 'recurrence':
            try:
                model = generate_repurchase_preview(config, mart['name'])
            except ValueError:
                # Unsupported declarations stay unplanned with no SQL in the report.
                continue
            # These are existing summarize_monthly_repurchase row guards, not
            # executed checks: duplicate_recurrence_customer and invalid_recurrence_outcome
            # for observation-insufficient rows claiming denominator eligibility.
            # The monthly count bound is already enforced by
            # _monthly_repurchase_ratio via its zero-denominator guard and divide_aggregates.
            # Show the already validated first-payment cohort grain without executing SQL.
            entry.update(status='synthetic_repurchase_preview', generated_sql=model.sql,
                         dialect=model.dialect, within_days=[model.window_days],
                         cohort_grain=mart['cohort_grain'],
                         complete_through=None, observation_end_status='unconfirmed',
                         checks_status='not_run',
                         checks_required=['recurrence_customer_unique',
                                          'recurrence_insufficient_observation_excluded',
                                          'recurrence_monthly_repeat_count_lte_eligible_count'])
            continue
        if mart['op'] == 'rank':
            # Use the already validated digest rather than importing the donor's identity subsystem.
            identity = object_rank.MartDefinitionIdentity(config['source_id'], mart['name'],
                                                          config['contract_version'], digest)
            # Only the existing generator may admit the fixed no-join fixture binding.
            try:
                rank = object_rank.generate_object_rank(config, mart['name'])
            except ValueError:
                continue
            if (rank.name != mart['name'] or rank.definition_identity != identity
                    or rank.dialect != 'sqlite' or rank.execution_ready is not False
                    or rank.params != (mart.get('top_n'),)):
                entry['unresolved'] = [{'path': path, 'reason': 'generated_definition_mismatch'}]
                continue
            # Both generated statements use the same validated N. Neither runs during planning.
            entry.update(status='rank_preview', generated_sql=rank.sql,
                         definition_identity=asdict(identity), generated_sql_params=list(rank.params),
                         generated_sql_dialect=rank.dialect, generated_sql_scope='synthetic_only',
                         rank_check_sql=rank.rank_check_sql, rank_check_sql_params=list(rank.params),
                         checks_status='not_run',
                         unresolved=[item for item in validation['unresolved']
                                     if item['path'].startswith(path + '.')])
            continue
        if mart['op'] != 'aggregate':
            continue
        dims = mart.get('by', [])
        dim_tables = sorted({dim.split('.', 1)[0] for dim in dims
                             if '.' in dim and dim.split('.', 1)[0] in config['tables']})
        unresolved = [item for item in validation['unresolved']
                      if item['path'].startswith(path + '.')]
        unresolved.extend(entry.get('unresolved', []))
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
                                      'measure_binding_and_types', 'grain_compatibility',
                                      *entry.get('checks_required', [])],
                     unresolved=unresolved)
        if dims:
            entry['checks_required'].append('join_path_and_multiplicity')
            # Display one common traversal only when the binding identifies both endpoints.
            anchors = {tuple(measure['source_tables']) for measure in measures}
            if len(dims) == len(dim_tables) == len(anchors) == 1 and len(next(iter(anchors))) == 1:
                (source,) = next(iter(anchors))
                (target,) = dim_tables
                if source != target:
                    steps, hold = _declared_traversal(config.get('relationships', []), config['tables'], source, target)
                    entry['checks_status'] = 'not_run'
                    if hold is not None:
                        unresolved.append({'path': f'{path}.by[0]', 'reason': hold})
                    else:
                        # These arrows are declarations, not evidence about joined data.
                        entry.update(join_path=[{'from': step.from_endpoint, 'to': step.to_endpoint}
                                                for step in steps], join_path_scope='declared_only')
        # Admit only fixed, single-grain fixtures after full-config validation.
        if dims or mart['grains'] not in (['day'], ['month']):
            continue
        monthly = mart['grains'] == ['month']
        generator = (daily_aggregate._generate_daily_fixture_for_monthly_rollup if monthly
                     else daily_aggregate.generate_daily_aggregate)
        try:
            daily = generator(config, mart['name'])
        except ValueError:
            continue
        identity = object_rank.MartDefinitionIdentity(config['source_id'], mart['name'],
                                                      config['contract_version'], digest)
        if (daily.name != mart['name'] or daily.definition_identity != identity
                or daily.dialect != 'sqlite' or daily.execution_ready is not False):
            unresolved.append({'path': path, 'reason': 'generated_definition_mismatch'})
            continue
        if monthly:
            # The internal daily SQL is not a monthly query. List only checks that
            # the local candidate actually performs, and do not run them here.
            entry['checks_required'].extend([
                'synthetic_daily_grain_unique',
                'synthetic_daily_totals_match_raw_events',
                'synthetic_monthly_count_matches_daily',
                'synthetic_monthly_amount_matches_daily',
            ])
            entry.update(checks_status='not_run', definition_identity=asdict(identity))
            continue
        entry.update(generated_sql=daily.sql, definition_identity=asdict(identity),
                     generated_sql_dialect=daily.dialect, generated_sql_scope='synthetic_only')
    return result
