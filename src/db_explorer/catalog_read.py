"""Allowlisted explorer reads on a live user-owned lease, never arbitrary SQL."""
from contextlib import contextmanager, nullcontext

from db_explorer.admission import Rejected, current_source_scope


_PG = {'pg.tree': 'tree', 'pg.describe': 'describe', 'pg.definition': 'definition',
       'pg.relationships': 'relationships', 'pg.stats': 'stats', 'pg.preview': 'preview',
       'pg.simple_preview': 'simple_preview', 'pg.exact_count': 'exact_count'}
_PG_PREVIEW_ARGS = {
    'pg.preview': ({'object_id'}, {'limit', 'sort_by', 'descending', 'filters'}),
    'pg.simple_preview': ({'object_id', 'offset', 'search'}, {'sort_by', 'descending'}),
}
_BATCH = {'batch.list': 'list_marts', 'batch.overview': 'overview', 'batch.method': 'method',
          'batch.build_sql': 'build_sql',
          'batch.history': 'refresh_history', 'batch.quality': 'quality',
          'batch.preview': 'preview', 'batch.simple_preview': 'simple_preview',
          'batch.structure': 'structure', 'batch.lineage': 'lineage', 'batch.examples': 'examples'}
_RT = {'rt.list': 'list_marts', 'rt.latest': 'latest_windows', 'rt.preview': 'preview',
       'rt.examples': 'examples'}
_PREVIEW_OPTIONS = {'offset', 'search', 'limit', 'sort_by', 'descending', 'filters'}


def build_masks(registry, configured_masks):
    if type(configured_masks) is not list:
        raise ValueError('masks must be an array')
    masks = {}
    for entry in configured_masks:
        if type(entry) is not dict or set(entry) != {'connection', 'schema', 'table', 'columns'}:
            raise ValueError('invalid mask rule')
        target = registry.resolve(entry['connection'])
        columns = entry['columns']
        names = (entry['schema'], entry['table'])
        if (type(columns) is not list or not columns or
                any(type(name) is not str or not name or '\x00' in name for name in (*names, *columns))):
            raise ValueError('invalid mask rule')
        masks.setdefault(target.id, {}).setdefault(names, set()).update(columns)
    return masks


def _in_scope(obj, tables):
    return (obj.get('kind') == 'table' and obj.get('catalog_kind') in ('r', 'p')
            and (obj.get('schema'), obj.get('name')) in tables)


def _scoped_tree(tree, tables):
    schemas = []
    for schema in tree['schemas']:
        selected = [obj for obj in schema['tables']
                    if obj.get('schema') == schema['name'] and _in_scope(obj, tables)]
        if selected:
            groups = {'tables': selected, 'views': [], 'functions': [], 'procedures': []}
            schemas.append({'id': schema['id'], 'name': schema['name'], **groups,
                            'counts': {group: len(objects) for group, objects in groups.items()}})
    return {'database': tree['database'], 'schemas': schemas}


@contextmanager
def _scoped_object(pg, connection, op, object_id, tables):
    from psycopg import Error, sql
    from db_explorer.postgres import PostgresConnectionError, _failure_reason

    # Keep identity checks and the catalog operation in one transaction. Row
    # reads keep their table locks until the final check and use live snapshots.
    reads_rows = op in {'pg.preview', 'pg.simple_preview', 'pg.exact_count'}
    try:
        with pg._cursor(connection) as cursor:
            if reads_rows:
                cursor.execute('SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ ONLY')
            else:
                cursor.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
            obj = pg._object(cursor, object_id)
            if not _in_scope(obj, tables):
                raise Rejected('object_not_found')
            if op == 'pg.exact_count' and obj['catalog_kind'] == 'r':
                # Keep the verified table locked before exact_count resolves the ID again.
                relation = sql.Identifier(obj['schema'], obj['name'])
                cursor.execute(sql.SQL('LOCK TABLE ONLY {} IN ACCESS SHARE MODE').format(relation))
                if pg._object(cursor, object_id) != obj:
                    raise Rejected('object_changed')
            yield obj
            if reads_rows and pg._object(cursor, object_id) != obj:
                raise Rejected('object_changed')
    except Error as error:
        raise PostgresConnectionError(_failure_reason(error, opening=False)) from None


def build_reader(registry, configured_masks, artifacts=None, *, ddl_history=None, current_scope=None,
                 retail_targets=frozenset(), country_bindings=None, stage2_enabled=False):
    """Apply the same live source callback as admission when source-only mode is enabled."""
    masks = build_masks(registry, configured_masks)
    country_bindings = country_bindings or {}

    def read(target, handle, op, args):
        from db_explorer.postgres import PostgresConnectionError

        tables = None
        if current_scope is not None and target.tab == 'operational':
            tables = current_source_scope(current_scope).get(target.id)
            if not tables:
                raise Rejected('object_not_found')
        if op in _PG and target.tab == 'operational' and target.engine == 'postgresql':
            from db_explorer import pg_catalog as pg

            required, optional = _PG_PREVIEW_ARGS.get(
                op, (set() if op == 'pg.tree' else {'object_id'}, set()),
            )
            if not required <= args.keys() <= required | optional:
                raise Rejected('invalid_request')
            connection = handle.connection
            try:
                if op == 'pg.tree':
                    tree = pg.tree(connection)
                    return tree if tables is None else _scoped_tree(tree, tables)
                check = (nullcontext() if tables is None else
                         _scoped_object(pg, connection, op, args['object_id'], tables))
                with check as scoped_object:
                    if op in _PG_PREVIEW_ARGS:
                        rules = masks.get(target.id, {})

                        def mask_for(obj):
                            if scoped_object is not None and obj != scoped_object:
                                raise Rejected('object_changed')
                            # A view can alias a masked source column.
                            if obj['kind'] == 'view' and rules:
                                raise Rejected('preview_unavailable')
                            return rules.get((obj.get('schema'), obj.get('name')), ())

                        return getattr(pg, _PG[op])(connection, masked_columns=(), mask_for=mask_for, **args)
                    if op == 'pg.definition':
                        def applied_history(schema, table):
                            if ddl_history is not None:
                                return ddl_history(target.id, schema, table)
                            # No registered provenance: never pass reconstruction off as original.
                            return {'source': 'registered_table_ddl', 'status': 'missing',
                                    'original': None, 'changes': []}

                        return pg.definition(connection, table_history=applied_history, **args)
                    result = getattr(pg, _PG[op])(connection, **args)
                    if tables is not None and op == 'pg.relationships':
                        return {direction: [
                            edge for edge in result[direction]
                            if all((edge[end]['schema'], edge[end]['name']) in tables for end in ('source', 'target'))
                        ] for direction in ('incoming', 'outgoing')} | {'references': []}
                    if tables is not None and op == 'pg.describe':
                        # Structured relationships above enforce scope for both endpoints.
                        return {**result, 'constraints': [row for row in result['constraints'] if row['kind'] != 'f']}
                    return result
            except pg.CatalogRequestError as error:
                raise Rejected(error.reason) from None
            except PostgresConnectionError as error:
                raise Rejected(error.reason) from None
        if op in _BATCH and target.tab == 'mart' and target.engine == 'postgresql':
            from db_explorer.mart_catalog import B5_SERVING_RELATION, BatchMartCatalog
            from db_explorer.pg_catalog import CatalogRequestError

            required = set() if op == 'batch.list' else {'binding_id', 'mart_id'}
            if op == 'batch.simple_preview':
                minimum = required | {'offset', 'search'}
                options = {'sort_by', 'descending'}
            else:
                minimum = required
                options = _PREVIEW_OPTIONS if op == 'batch.preview' else set()
            if not minimum <= args.keys() <= minimum | options or not _valid_strings({key: args[key] for key in required}):
                raise Rejected('invalid_request')
            if target in country_bindings:
                from db_explorer.country_mart_catalog import COUNTRY_SERVING_RELATION, CountryMartCatalog

                # Fixed preview uses the same receipt-bound snapshot as the metadata, not the SQL editor.
                if op not in {'batch.list', 'batch.overview', 'batch.build_sql', 'batch.lineage',
                              'batch.preview', 'batch.simple_preview'}:
                    return {'status': 'unsupported'}
                receipt, sql_bytes = country_bindings[target]
                catalog = CountryMartCatalog(handle.connection, receipt=receipt, sql_bytes=sql_bytes)
                if op in {'batch.preview', 'batch.simple_preview'}:
                    args = {**args, 'masked_columns': masks.get(target.id, {}).get(COUNTRY_SERVING_RELATION, ())}
                try:
                    return getattr(catalog, _BATCH[op])(**args)
                except CatalogRequestError as error:
                    raise Rejected(error.reason) from None
            if target in retail_targets:
                from db_explorer.retail_mart_catalog import RETAIL_SERVING_SCHEMA, RetailMartCatalog

                if op not in {'batch.list', 'batch.overview', 'batch.simple_preview'}:
                    return {'status': 'unsupported'}
                catalog = RetailMartCatalog(handle.connection)
                if op == 'batch.simple_preview':
                    relation = (RETAIL_SERVING_SCHEMA, args['mart_id'])
                    args = {**args, 'masked_columns': masks.get(target.id, {}).get(relation, ())}
                try:
                    return getattr(catalog, _BATCH[op])(**args)
                except CatalogRequestError as error:
                    raise Rejected(error.reason) from None
            catalog = BatchMartCatalog(handle.connection)
            if op == 'batch.method' and artifacts is not None:
                return catalog.method(**args, **artifacts(target.id, args['binding_id'], args['mart_id']))
            if op == 'batch.build_sql':
                config = artifacts(target.id, args['binding_id'], args['mart_id']) if artifacts is not None else {}
                return catalog.build_sql(**args, connection_id=target.id, source_config=config.get('source_config'),
                                         approved_sql=config.get('approved_sql'))
            if op == 'batch.lineage' and artifacts is not None:
                config = artifacts(target.id, args['binding_id'], args['mart_id'])
                return catalog.lineage(**args, source_config=config.get('source_config'),
                                       model_config=config.get('model_config'))
            if op in {'batch.preview', 'batch.simple_preview', 'batch.structure'}:
                # Serving policy comes from the installation, never the query payload.
                columns = masks.get(target.id, {}).get(B5_SERVING_RELATION, ())
                args = {**args, 'masked_columns': tuple(columns)}
            try:
                return getattr(catalog, _BATCH[op])(**args)
            except CatalogRequestError as error:
                raise Rejected(error.reason) from None
        if op in _RT and target.tab == 'mart' and target.engine == 'clickhouse':
            from db_explorer.mart_catalog import RealtimeMartCatalog, _WINDOW_FIELDS
            from db_explorer.pg_catalog import CatalogRequestError

            required = set() if op == 'rt.list' else {'name'}
            options = _PREVIEW_OPTIONS if op == 'rt.preview' else set()
            if not required <= args.keys() <= required | options or not _valid_strings({key: args[key] for key in required}):
                raise Rejected('invalid_request')
            columns = masks.get(target.id, {}).get(tuple(args.get('name', '').split('.', 1)), ())
            if op == 'rt.latest' and set(_WINDOW_FIELDS).intersection(columns):
                # Window fields include status/time keys used to interpret the whole response.
                return {'status': 'unavailable', 'reason': 'masked_window_metadata'}
            if op == 'rt.preview':
                args = {**args, 'masked_columns': columns}
            try:
                return getattr(RealtimeMartCatalog(handle, installed=True), _RT[op])(**args)
            except CatalogRequestError as error:
                raise Rejected(error.reason) from None
        raise Rejected('unknown_operation')

    def read_with_stage2(target, handle, op, args):
        if (target.tab != 'mart' or target.engine != 'postgresql' or op not in _BATCH):
            return read(target, handle, op, args)
        pending_detail = type(args.get('binding_id')) is str and args['binding_id'].startswith('stage2:')
        if op != 'batch.list' and not pending_detail:
            return read(target, handle, op, args)
        from db_explorer.pg_catalog import CatalogRequestError
        from db_explorer.stage2_current_registry import CurrentRegistryCatalog

        catalog = CurrentRegistryCatalog(handle.connection, masks=masks.get(target.id, {}))
        if op == 'batch.list':
            # Preserve legacy/Country output when the reader has no enrolled Stage2 schema.
            previous = read(target, handle, op, args)
            result = catalog.list_marts()
            extra = result.get('marts', [])
            unpublished = result.get('stage2_unpublished') is True
            if not extra and not unpublished:
                return previous
            return {**previous, 'status': 'ok', 'marts': [*previous.get('marts', []), *extra],
                    'stage2_unpublished': unpublished}

        required = {'binding_id', 'mart_id'}
        minimum = required | {'offset', 'search'} if op == 'batch.simple_preview' else required
        options = ({'sort_by', 'descending'} if op == 'batch.simple_preview'
                   else _PREVIEW_OPTIONS if op == 'batch.preview' else set())
        if not minimum <= args.keys() <= minimum | options or not _valid_strings({key: args[key] for key in required}):
            raise Rejected('invalid_request')
        if op not in {'batch.overview', 'batch.preview', 'batch.simple_preview', 'batch.lineage', 'batch.build_sql'}:
            return {'status': 'unsupported'}
        try:
            return getattr(catalog, _BATCH[op])(**args)
        except CatalogRequestError as error:
            raise Rejected(error.reason) from None

    return read_with_stage2 if stage2_enabled else read


def _valid_strings(args):
    return all(type(value) is str and 0 < len(value) <= 256 and value.isprintable() for value in args.values())
