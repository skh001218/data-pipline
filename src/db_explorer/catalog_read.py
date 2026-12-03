"""Allowlisted explorer reads on a live user-owned lease, never arbitrary SQL."""
from db_explorer.admission import Rejected


_PG = {'pg.tree': 'tree', 'pg.describe': 'describe', 'pg.definition': 'definition',
       'pg.relationships': 'relationships', 'pg.stats': 'stats', 'pg.preview': 'preview',
       'pg.exact_count': 'exact_count'}
_BATCH = {'batch.list': 'list_marts', 'batch.overview': 'overview', 'batch.method': 'method',
          'batch.history': 'refresh_history', 'batch.quality': 'quality',
          'batch.preview': 'preview', 'batch.structure': 'structure'}
_RT = {'rt.list': 'list_marts', 'rt.latest': 'latest_windows'}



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

            allowed = {'object_id', 'limit', 'sort_by', 'descending', 'filters'}
            if (op == 'pg.tree' and args or op == 'pg.preview' and
                    ('object_id' not in args or not args.keys() <= allowed) or
                    op not in {'pg.tree', 'pg.preview'} and args.keys() != {'object_id'}):
                raise Rejected('invalid_request')
            connection = handle.connection
            try:
                if op == 'pg.preview':
                    rules = masks.get(target.id, {})

                    def mask_for(obj):
                        # A view can alias a masked source column; no evidence of its lineage here.
                        if obj['kind'] == 'view' and rules:
                            raise Rejected('preview_unavailable')
                        return rules.get((obj.get('schema'), obj.get('name')), ())

                    return pg.preview(connection, masked_columns=(), mask_for=mask_for, **args)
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
            options = {'limit', 'sort_by', 'descending', 'filters'} if op == 'batch.preview' else set()
            if not required <= args.keys() <= required | options or not _valid_strings({key: args[key] for key in required}):
                raise Rejected('invalid_request')
            catalog = BatchMartCatalog(handle.connection)
            if op == 'batch.method' and artifacts is not None:
                return catalog.method(**args, **artifacts(target.id, args['binding_id'], args['mart_id']))
            if op in {'batch.preview', 'batch.structure'}:
                # Serving policy comes from the installation, never the query payload.
                columns = masks.get(target.id, {}).get(B5_SERVING_RELATION, ())
                args = {**args, 'masked_columns': tuple(columns)}
            try:
                return getattr(catalog, _BATCH[op])(**args)
            except CatalogRequestError as error:
                raise Rejected(error.reason) from None
        if op in _RT and target.tab == 'mart' and target.engine == 'clickhouse':
            from db_explorer.mart_catalog import RealtimeMartCatalog, _WINDOW_FIELDS

            if args.keys() != (set() if op == 'rt.list' else {'name'}) or not _valid_strings(args):
                raise Rejected('invalid_request')
            if op == 'rt.latest' and set(_WINDOW_FIELDS) & masks.get(target.id, {}).get(
                    tuple(args['name'].split('.', 1)), set()):
                # Window fields include status/time keys used to interpret the whole response.
                return {'status': 'unavailable', 'reason': 'masked_window_metadata'}
            return getattr(RealtimeMartCatalog(handle, installed=True), _RT[op])(**args)
        raise Rejected('unknown_operation')

    return read


def _valid_strings(args):
    return all(type(value) is str and 0 < len(value) <= 256 and value.isprintable() for value in args.values())
