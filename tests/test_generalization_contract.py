"""실제 데이터와 서비스 없이 G0 계약과 매핑 경계를 확인한다."""
import copy
from hashlib import sha256
import tempfile
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
from generalization.contracts import ContractError, common_event_select, load_contract, validate_contract


class ContractTests(unittest.TestCase):
    def setUp(self):
        self.contract = load_contract(ROOT / 'sources/rees46.yaml')

    def rejected(self, contract, path):
        with self.assertRaises(ContractError) as error:
            validate_contract(contract)
        self.assertIn(path, str(error.exception))

    def test_valid_contract(self):
        self.assertEqual(validate_contract(self.contract), self.contract)
        self.assertEqual(self.contract['marts'], [
            'mart_daily_kpi', 'mart_funnel_reach', 'mart_funnel_ordered'])

    def test_identity_uses_existing_file_record_derivation(self):
        # 원계약의 파생 규칙과 이미 계산된 ID의 SQL 보존을 함께 확인한다.
        with self.subTest(boundary='source_yaml'):
            self.assertEqual(self.contract['identity'], {'event_id': 'file_record'})
        desired = copy.deepcopy(self.contract)
        desired['identity'] = {'event_id': 'file_record'}
        with self.subTest(boundary='validator_accepts_file_record'):
            self.assertEqual(validate_contract(desired)['identity'], desired['identity'])
        with self.subTest(boundary='validator_rejects_invented_provided'):
            invalid = copy.deepcopy(self.contract)
            invalid['identity'] = {'event_id': 'provided', 'from': 'source_event_id'}
            self.rejected(invalid, 'identity')

    def test_raw_file_sha_is_attribute(self):
        raw = (ROOT / 'sources/rees46.yaml').read_bytes()
        self.assertEqual(self.contract.contract_sha256, sha256(raw).hexdigest())
        self.assertNotIn('contract_sha256', self.contract)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'contract.yaml'
            path.write_bytes(raw + b'\n# same meaning, different raw bytes\n')
            other = load_contract(path)
        self.assertEqual(other, self.contract)
        self.assertNotEqual(other.contract_sha256, self.contract.contract_sha256)
        bad = dict(self.contract, contract_sha256='injected')
        self.rejected(bad, 'contract_sha256')

    def test_optional_funnel_for_daily_only(self):
        daily = copy.deepcopy(self.contract)
        daily['marts'] = ['mart_daily_kpi']
        del daily['funnel']
        self.assertEqual(validate_contract(daily), daily)

    def test_required_and_unknown(self):
        for key in self.contract:
            bad = copy.deepcopy(self.contract)
            del bad[key]
            self.rejected(bad, key)
        for path in [('unexpected',), ('input', 'path'), ('fields', 'action', 'sql')]:
            bad = copy.deepcopy(self.contract)
            node = bad
            for part in path[:-1]:
                node = node[part]
            node[path[-1]] = 'injected'
            self.rejected(bad, '.'.join(path))

    def test_identifier_and_exact_types(self):
        for value in ['rees46;drop', 'UPPER', 'x', 42, True]:
            bad = copy.deepcopy(self.contract)
            bad['source_id'] = value
            self.rejected(bad, 'source_id')
        for path, value in [(('contract_version',), True),
                            (('execution', 'stream', 'enabled'), 0),
                            (('quality', 'block_if_quarantine_ratio_over'), True),
                            (('fields', 'action', 'from'), 'event_type;drop')]:
            bad = copy.deepcopy(self.contract)
            node = bad
            for key in path[:-1]:
                node = node[key]
            node[path[-1]] = value
            self.rejected(bad, '.'.join(path))

    def test_g0_pattern_conditions(self):
        changes = [
            (('log_type',), 'request'),
            (('marts',), ['daily_activity']),
            (('marts',), ['mart_daily_kpi', 'mart_daily_kpi']),
            (('session', 'mode'), 'inactivity'),
            (('execution', 'stream', 'enabled'), True),
            (('fields', 'actor_id', 'pii'), 'hash'),
            (('slack', 'llm_dimension_allowlist'), ['action']),
            (('quality', 'quarantine_on'), ['invented']),
            (('funnel', 'steps'), ['view', 'purchase']),
            (('funnel', 'steps'), ['view', "cart';drop", 'purchase']),
            (('fields', 'attributes'), ['price']),
        ]
        for path, value in changes:
            bad = copy.deepcopy(self.contract)
            node = bad
            for key in path[:-1]:
                node = node[key]
            node[path[-1]] = value
            self.rejected(bad, '.'.join(path))
        bad = copy.deepcopy(self.contract)
        del bad['fields']['action']
        self.rejected(bad, 'fields.action')

    def test_sql_preserves_existing_identity_null_and_context(self):
        sql = common_event_select(self.contract, 'fixture', 'events')
        for fragment in ['"source_event_id" AS "event_id"', '"user_id" AS "actor_id"',
                         '"event_type" AS "action"', '"product_id" AS "object_id"',
                         '"session_key" AS "session_key"', '"event_ts_utc" AS "event_ts_utc"',
                         '"event_date" AS "event_date"', '"quality_flags" AS "quality_flags"',
                         '"data_origin" AS "data_origin"', 'NULL::numeric AS "amount"',
                         'NULL::numeric AS "quantity"', 'to_jsonb("raw") AS "attributes"',
                         'FROM "fixture"."events" AS "raw"']:
            self.assertIn(fragment, sql)
        for forbidden in ['WHERE', 'sha256', 'md5', 'coalesce']:
            self.assertNotIn(forbidden, sql)
        for schema, table, key in [('x;drop', 'events', 'schema'), ('ok', 'x.y', 'table')]:
            with self.assertRaises(ContractError) as error:
                common_event_select(self.contract, schema, table)
            self.assertIn(key, str(error.exception))


if __name__ == '__main__':
    unittest.main()
