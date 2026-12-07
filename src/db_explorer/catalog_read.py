"""Allowlisted explorer reads on a live user-owned lease, never arbitrary SQL."""
from db_explorer.admission import Rejected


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


def build_reader(registry, configured_masks, artifacts=None, *, ddl_history=None):
    masks = build_masks(registry, configured_masks)

    def read(target, handle, op, args):
        from db_explorer.postgres import PostgresConnectionError

        if op in _PG and target.tab == 'operational' and target.engine == 'postgresql':
            from db_explorer import pg_catalog as pg

            required, optional = _PG_PREVIEW_ARGS.get(
                op, (set() if op == 'pg.tree' else {'object_id'}, set()),
            )
            if not required <= args.keys() <= required | optional:
                raise Rejected('invalid_request')
            connection = handle.connection
            try:
                if op in _PG_PREVIEW_ARGS:
                    rules = masks.get(target.id, {})

                    def mask_for(obj):
                        # A view can alias a masked source column; no evidence of its lineage here.
                        if obj['kind'] == 'view' and rules:
                            raise Rejected('preview_unavailable')
                        return rules.get((obj.get('schema'), obj.get('name')), ())

                    return getattr(pg, _PG[op])(
                        connection, masked_columns=(), mask_for=mask_for, **args,
                    )
                if op == 'pg.definition':
                    def applied_history(schema, table):
                        if ddl_history is not None:
                            return ddl_history(target.id, schema, table)
                        # No registered provenance: never pass reconstruction off as original.
                        return {'source': 'registered_table_ddl', 'status': 'missing',
                                'original': None, 'changes': []}

                    return pg.definition(connection, table_history=applied_history, **args)
                return getattr(pg, _PG[op])(connection, **args)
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

    return read


def _valid_strings(args):
    return all(type(value) is str and 0 < len(value) <= 256 and value.isprintable() for value in args.values())
