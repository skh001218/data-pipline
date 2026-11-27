"""Drive the whole demo sequence while doubling only resource and PG effects."""
from decimal import Decimal
import re

from generalization.demo_bulk_offline import DemoBulkError
from generalization.demo_postgres_once import prepare_demo_once, run_demo_once
from test_demo_bulk_offline import inputs
from test_demo_postgres_catalog import CatalogCursor, PINS, RUN


class Session(CatalogCursor):
    # Keep persisted rows separate from writes until the commit call.
    def __init__(self, failure=None):
        super().__init__()
        self.trace = []
        self.pending = {}  # table -> list of rows in writer's parameter order
        self.saved = {}
        self.failure = failure
        self.connection.commit = self.commit
        self.connection.rollback = self.rollback

    def execute(self, query, params):
        if 'FROM pg_catalog.' in query:
            self.trace.append('catalog')
            return super().execute(query, params)
        if query.startswith('INSERT'):
            self.trace.append('write')
            match = re.search(r'\."(app_events|access_log|order_items)"', query)
            assert match and not self.saved
            self.pending.setdefault(match[1], []).append(params)
            return
        self.trace.append('readback')
        assert self.saved and 'LIMIT %s' in query
        match = re.search(r'\."(app_events|access_log|order_items)"', query)
        assert match and params == ({'app_events': 2, 'access_log': 2, 'order_items': 3}[match[1]],)
        # Simulate bound INSERT values being stored and returned by the DB.
        rees, nasa, retail = ('app_events', 'access_log', 'order_items')
        indexes = {rees: (4, 3, 2, 8), nasa: (6, 7, 2), retail: (0, 1, 3, 4, 5, 6)}
        self.rows = [tuple(row[i] for i in indexes[match[1]]) for row in self.saved[match[1]]]
        if self.failure == 'bad_readback':
            self.rows = []

    def commit(self):
        self.trace.append('commit')
        self.saved, self.pending = self.pending, {}
        if self.failure == 'commit_unknown':
            raise RuntimeError('private details')

    def rollback(self):
        self.trace.append('rollback')
        self.pending.clear()


def run(tmp_path, *, failure=None):
    cursor = Session(failure)
    plan = prepare_demo_once(RUN)
    def provision(request):
        cursor.trace.append('creation_receipt')
        assert request is plan and len(request.targets) == 3
        assert len(request.creation_sql) == 9 and not any('IF NOT EXISTS' in sql for sql in request.creation_sql)
        assert request.creation_sql[0] == f'CREATE SCHEMA "elp_demo_{RUN}_rees46"'
        assert '"price" numeric,' in request.creation_sql[2]
        return cursor, PINS
    def recover(status):
        assert status in {'fixture_match', 'readback_mismatch'}
        cursor.trace.append('recover')
        return True  # Native ownership recheck and absence are not tested.
    result = run_demo_once(plan, provision=provision, synthetic_inputs=lambda: inputs(tmp_path), recover=recover)
    return result, cursor


def test_single_demo_flow_reuses_pinned_entrypoints_and_reads_back(tmp_path):
    result, cursor = run(tmp_path)
    assert result.status == 'fixture_match' and result.cleanup == 'absence_reported'
    assert result.counts == (1, 1, 2)
    assert cursor.trace == ['creation_receipt', 'catalog', 'catalog', 'catalog', *['write']*4,
                            'commit', *['readback']*3, 'recover']
    assert cursor.saved['order_items'][0][-1] == Decimal('2.5499999999999998')
    assert prepare_demo_once(RUN).bounds == (512, 1, 64, 120)


def test_demo_once_preserves_first_failure_without_retry(tmp_path):
    result, cursor = run(tmp_path, failure='commit_unknown')
    assert result.status == 'load_commit_unknown' and result.cleanup == 'held'
    assert cursor.trace[-1] == 'commit' and cursor.trace.count('creation_receipt') == 1
    assert 'recover' not in cursor.trace and 'readback' not in cursor.trace
    result, cursor = run(tmp_path, failure='bad_readback')
    assert result.status == 'readback_mismatch' and result.cleanup == 'absence_reported'
    assert cursor.trace[-2:] == ['readback', 'recover']
