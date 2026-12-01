"""Drive the real catalog adapter using a cursor double only."""
import pytest

from generalization.source_v2.inspect_postgres import inspect_catalog

TABLE = 'Order Items "fixture"'
SCHEMA = 'Scoped schema "fixture"'
CONFIG = {'contract_version': 2, 'source_id': 'fixture',
          'connection': {'kind': 'postgres', 'secret_ref': 'UNRESOLVED_TEST_REF', 'read_from': 'replica_or_cdc'},
          'tables': {TABLE: {'role': 'entity_state', 'capture': 'cdc', 'key': ['order_id', 'line_no']}}}


class Cursor:
    # Script exact result shapes; fail on any unexpected statement or identifier interpolation.
    def __init__(self, results):
        self.results = iter(results)
        self.calls = []

    def execute(self, sql, params=()):
        assert sql.lstrip().upper().startswith('SELECT ')
        assert TABLE not in sql and SCHEMA not in sql and 'UNRESOLVED_TEST_REF' not in sql
        self.calls.append(tuple(params))
        self.rows = next(self.results)

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows


def test_catalog_bound_values_flow_to_existing_decision():
    cursor = Cursor([[(True,)], [(4200, 'r', False)],
                     [('order_id', 'bigint', True), ('line_no', 'integer', True)], [(True,)]])

    def compatible(table, role, column, observed_type):
        return table == TABLE and role == 'entity_state' and observed_type == {
            'order_id': 'bigint', 'line_no': 'integer'}[column]

    report = inspect_catalog(CONFIG, cursor, schema=SCHEMA, type_compatible=compatible,
                             account_writes=False)
    assert cursor.calls == [(), (SCHEMA, TABLE), (4200, ['order_id', 'line_no']),
                            (4200, ['order_id', 'line_no'])]
    assert report['allowed_on_catalog_observations'] and not report['execution_ready']
    assert report['issues'] == []
    assert report['tables'][TABLE]['columns']['order_id']['type_name'] == 'bigint'
    assert report['tables'][TABLE]['duplicate_keys'] is False


@pytest.mark.parametrize('readonly,scoped_write,account_writes,reason', [
    (True, None, False, 'write_capability_unknown'),
    (True, False, None, 'write_capability_unknown'),
    (True, True, False, 'writes_observed'),
    (None, False, False, 'transaction_read_only_unconfirmed'),
])
def test_refuses_uncertain_or_unsafe_privileges(readonly, scoped_write, account_writes, reason):
    cursor = Cursor([[(readonly,)], [(4200, 'r', scoped_write)]])
    report = inspect_catalog(CONFIG, cursor, schema=SCHEMA, account_writes=account_writes)
    assert not report['allowed_on_catalog_observations'] and not report['execution_ready']
    assert any(issue['code'] == reason for issue in report['issues'])
    assert len(cursor.calls) == (1 if readonly is not True else 2)


def test_missing_uniqueness_proof_is_not_a_clean_duplicate_sample():
    cursor = Cursor([[(True,)], [(4200, 'r', False)],
                     [('order_id', 'bigint', True), ('line_no', 'integer', True)], [(False,)]])
    report = inspect_catalog(CONFIG, cursor, schema=SCHEMA,
                             type_compatible=lambda *_: True, account_writes=False)
    assert not report['allowed_on_catalog_observations']
    assert report['tables'][TABLE]['duplicate_keys'] is None
    assert report['issues'] == [{'path': f'tables.{TABLE}.key', 'code': 'duplicate_keys_unknown'}]


def test_file_inspect_refuses_before_catalog_access():
    config = {'contract_version': 2, 'source_id': 'fixture',
              'connection': {'kind': 'file'}, 'files': ['sample.csv']}
    cursor = Cursor([])
    report = inspect_catalog(config, cursor, schema=SCHEMA)
    assert cursor.calls == []
    assert report['configuration_valid'] is True and report['execution_ready'] is False
    assert report['allowed_on_catalog_observations'] is False
    assert report['transaction_read_only'] is None and report['tables'] == {}
    assert report['issues'] == [{'path': 'connection.kind', 'code': 'inspect_requires_postgres'}]
