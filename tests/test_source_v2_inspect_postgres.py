"""Drive the real catalog adapter using a cursor double only."""
from copy import deepcopy
import json

from psycopg import Error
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
        self.statements = []

    def execute(self, sql, params=()):
        assert sql.lstrip().upper().startswith('SELECT ')
        assert TABLE not in sql and SCHEMA not in sql and 'UNRESOLVED_TEST_REF' not in sql
        self.calls.append(tuple(params))
        self.statements.append(sql)
        self.rows = next(self.results)

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows


def test_catalog_bound_values_flow_to_existing_decision():
    cursor = Cursor([[(True,)], [(4200, 'r', False)],
                     [('order_id', 'bigint', True), ('line_no', 'integer', True)], [(True,)], []])

    def compatible(table, role, column, observed_type):
        return table == TABLE and role == 'entity_state' and observed_type == {
            'order_id': 'bigint', 'line_no': 'integer'}[column]

    report = inspect_catalog(CONFIG, cursor, schema=SCHEMA, type_compatible=compatible,
                             account_writes=False)
    assert cursor.calls == [(), (SCHEMA, TABLE), (4200, ['order_id', 'line_no']),
                            (4200, ['order_id', 'line_no']),
                            ([4200], [4200], '{"4200": ["order_id", "line_no"]}',
                             '{"4200": ["order_id", "line_no"]}')]
    assert report['allowed_on_catalog_observations'] and not report['execution_ready']
    assert report['issues'] == []
    assert report['tables'][TABLE]['columns']['order_id']['type_name'] == 'bigint'
    assert report['tables'][TABLE]['duplicate_keys'] is False


@pytest.mark.parametrize('readonly,scoped_write,account_writes,reason', [
    (True, None, False, 'write_capability_unknown'),
    (True, False, None, 'write_capability_unknown'),
    (True, True, False, 'writes_observed'),
    (False, False, False, 'transaction_writable'),
    (None, False, False, 'transaction_read_only_unconfirmed'),
])
def test_refuses_uncertain_or_unsafe_privileges(readonly, scoped_write, account_writes, reason):
    cursor = Cursor([[(readonly,)], [(4200, 'r', scoped_write)]])
    report = inspect_catalog(CONFIG, cursor, schema=SCHEMA, account_writes=account_writes)
    assert not report['allowed_on_catalog_observations'] and not report['execution_ready']
    assert any(issue['code'] == reason for issue in report['issues'])
    assert report['relationship_drafts'] == []
    assert len(cursor.calls) == (1 if readonly is not True else 2)


def test_missing_uniqueness_proof_is_not_a_clean_duplicate_sample():
    cursor = Cursor([[(True,)], [(4200, 'r', False)],
                     [('order_id', 'bigint', True), ('line_no', 'integer', True)], [(False,)]])
    report = inspect_catalog(CONFIG, cursor, schema=SCHEMA,
                             type_compatible=lambda *_: True, account_writes=False)
    assert not report['allowed_on_catalog_observations']
    assert report['relationship_drafts'] == []
    assert len(cursor.calls) == 4
    assert report['tables'][TABLE]['duplicate_keys'] is None
    assert report['issues'] == [{'path': f'tables.{TABLE}.key', 'code': 'duplicate_keys_unknown'}]


def test_catalog_drafts_only_ordered_pairs_between_scoped_relations():
    config = deepcopy(CONFIG)
    config['tables']['orders'] = {'role': 'entity_state', 'capture': 'cdc', 'key': ['id', 'batch']}
    before = deepcopy(config)
    approved = (4200, 4300, ['line_no', 'order_id'], ['batch', 'id'])
    # A same-named table in another schema has a different OID, as does an unlisted table.
    other_schema_same_name, unlisted_table = 5300, 4400
    cursor = Cursor([[(True,)], [(4200, 'r', False)], [(4300, 'r', False)],
                     [('order_id', 'bigint', True), ('line_no', 'integer', True)], [(True,)],
                     [('id', 'bigint', True), ('batch', 'integer', True)], [(True,)],
                     [approved, approved, (4200, other_schema_same_name, ['order_id'], ['id']),
                      (other_schema_same_name, 4300, ['order_id'], ['id']),
                      (unlisted_table, 4300, ['order_id'], ['id']),
                      (4200, unlisted_table, ['order_id'], ['id']),
                      (4200, 4300, ['not_in_scope'], ['id'])]])
    report = inspect_catalog(config, cursor, schema=SCHEMA, type_compatible=lambda *_: True,
                             account_writes=False)
    assert report['relationship_drafts'] == [
        {'from_table': TABLE, 'from_columns': ['line_no', 'order_id'],
         'to_table': 'orders', 'to_columns': ['batch', 'id'], 'requires_review': True},
    ]
    assert report['allowed_on_catalog_observations'] and not report['execution_ready']
    assert config == before
    assert cursor.calls[1:3] == [(SCHEMA, TABLE), (SCHEMA, 'orders')]
    sql = cursor.statements[-1]
    assert 'dst.pos = src.pos' in sql and sql.count('ORDER BY src.pos') == 2
    assert 'k.conrelid = ANY(%s::oid[]) AND k.confrelid = ANY(%s::oid[])' in sql
    src_oids, dst_oids, src_cols, dst_cols = cursor.calls[-1]
    assert src_oids == dst_oids == [4200, 4300]
    assert json.loads(src_cols) == json.loads(dst_cols) == {'4200': ['order_id', 'line_no'], '4300': ['id', 'batch']}
    print(f'drafts={report["relationship_drafts"]}; out-of-scope drafts=0; SELECT-only; execution_ready=False')


def test_fk_catalog_error_never_returns_drafts_or_driver_text():
    class BrokenCatalog(Cursor):
        def fetchall(self):
            # Fail only when reading FK metadata, after the column/key checks succeed.
            if len(self.calls) == 5:
                raise Error('private driver detail')
            return super().fetchall()

    cursor = BrokenCatalog([[(True,)], [(4200, 'r', False)],
                            [('order_id', 'bigint', True), ('line_no', 'integer', True)], [(True,)], []])
    report = inspect_catalog(CONFIG, cursor, schema=SCHEMA, type_compatible=lambda *_: True,
                             account_writes=False)
    assert report['issues'] == [{'path': 'connection', 'code': 'catalog_read_failed'}]
    assert report['relationship_drafts'] == [] and not report['allowed_on_catalog_observations']
    assert report['execution_ready'] is False
    assert 'private driver detail' not in repr(report)
    print('FK read error: catalog_read_failed; no drafts or driver detail')
