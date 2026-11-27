"""Exercise the new catalog path without DB or re-running the mapper fixtures."""
from functools import partial
from types import SimpleNamespace

import pytest

from generalization.demo_bulk_offline import DemoBulkError
from generalization.demo_postgres_catalog import observe_demo_catalog
from generalization.demo_postgres_writer import CoreDemoPostgresWriter, DemoOwnership, plan_demo_creation

RUN = '0123456789abcdef0123456789abcdef'
PINS = DemoOwnership(RUN, 'isolated_demo', 101, 'demo_owner', ((11, 21), (12, 22), (13, 23)))


class CatalogCursor:
    # Catalog rows are independent of the ownership receipt passed to the writer.
    def __init__(self):
        self.connection = SimpleNamespace(autocommit=False, info=SimpleNamespace(
            transaction_status=SimpleNamespace(name='INTRANS')))
        self.calls = []
        plans = plan_demo_creation(RUN)
        self.database = [('isolated_demo', 101, 'demo_owner', 'demo_owner')]
        self.relations = [
            (p.schema, i+10, 'demo_owner', f'elp_demo_run:{RUN}', p.table, i+20,
             'demo_owner', 'r', 'p', True) for i, p in enumerate(plans, 1)
        ][::-1]  # Inventory need not arrive in creation order.
        aliases = {'text[]': '_text', 'bigint': 'int8'}
        self.columns = [(i+20, col, 'pg_catalog', aliases.get(typ, typ), -1, not nullable, '', '', False)
                        for i, p in enumerate(plans, 1) for col, typ, nullable in p.columns]

    def execute(self, query, params):
        # This double accepts only catalog SELECTs; writes would fail the test immediately.
        assert query.lstrip().startswith('SELECT') and RUN not in query
        self.calls.append((query, params))
        if 'pg_catalog.pg_database' in query:
            assert params == ()
            self.rows = self.database
        elif 'pg_catalog.pg_attribute' in query:
            assert params == ([21, 22, 23],)
            self.rows = self.columns
        else:
            assert params == ([f'elp_demo_{RUN}_{source}' for source in ('rees46', 'nasa_http', 'online_retail_ii')],)
            self.rows = self.relations

    def fetchall(self):
        return self.rows


def activate(cursor):
    return CoreDemoPostgresWriter(cursor, RUN, ownership=PINS,
                                  observe=partial(observe_demo_catalog, run_id=RUN))


def test_exact_catalog_can_activate_existing_writer():
    cursor = CatalogCursor()
    assert isinstance(activate(cursor), CoreDemoPostgresWriter)
    assert len(cursor.calls) == 3
    assert 'a.attnum' in cursor.calls[2][0]


def test_wrong_catalog_cannot_activate_existing_writer():
    cursor = CatalogCursor()
    cursor.database = [('isolated_demo', 999, 'demo_owner', 'demo_owner')]
    with pytest.raises(DemoBulkError, match='^demo_target_mismatch$'):
        activate(cursor)
    cursor = CatalogCursor()
    oid, name, ns, typ, mod, notnull, generated, identity, default = cursor.columns[0]
    cursor.columns[0] = (oid, name, ns, typ, mod, not notnull, generated, identity, default)
    with pytest.raises(DemoBulkError, match='^demo_target_mismatch$'):
        activate(cursor)
    cursor = CatalogCursor()
    schema, ns_oid, owner, marker, _, _, table_owner, kind, persistence, safe = cursor.relations[0]
    cursor.relations.append((schema, ns_oid, owner, marker, 'other_table', 24,
                             table_owner, kind, persistence, safe))
    with pytest.raises(DemoBulkError, match='^demo_ownership_unconfirmed$'):
        activate(cursor)
    assert len(cursor.calls) == 2  # No column reads on out-of-scope relations.
