"""고정 합성 질문의 scripted double 검사다. 실제 LLM 정확도를 측정하지 않는다."""
from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
from threading import Barrier
import unittest

ROOT = Path(__file__).resolve().parents[1]
from generalization.catalog import build_catalog, validate_query, SPECS
from generalization.slack_menu import SlackController
from generalization.slack_natural import IR_FIELDS, NaturalBoundary


def ir(source, metric, start, end, action=None):
    return dict(source_id=source, metric=metric, dimension_filters={} if action is None else {'action': action},
                grain='day', **{'from': start, 'to': end})


def catalog():
    contracts, publications = [], {}
    bounds = {'nasa_http': ('1995-07-01', '1995-07-31'),
              'rees46': ('2019-10-01', '2019-10-31'),
              'online_retail_ii': ('2010-12-01', '2010-12-31')}
    for sid, (kind, metrics) in SPECS.items():
        tables = sorted({m[0] for m in metrics.values()})
        contracts.append(dict(source_id=sid, log_type=kind, contract_version=1, marts=tables))
        publications[sid] = dict(schema='synthetic_only', tables=tables,
                                date_from=bounds[sid][0], date_to=bounds[sid][1],
                                dimension_values={'action': ['200', '404', '500']})
    return build_catalog(contracts, publications)


class ServiceDouble:
    def __init__(self):
        self.catalog = catalog()
        self.queries = []

    def validate(self, query):
        return validate_query(self.catalog, query)

    def run(self, query):
        self.queries.append(deepcopy(self.validate(query)))
        return {'kind': 'result'}


class ControllerDouble(SlackController):
    """기존 submit/guard/context를 그대로 쓰고 실행·렌더링만 오프라인으로 대체한다."""
    def __init__(self):
        super().__init__(ServiceDouble(), allowed_channels=['C_TEST', 'C_OTHER'], output_dir='unused')
        self.submissions = []

    def submit(self, query, **context):
        self.submissions.append(deepcopy(query))
        return super().submit(query, **context)

    def _execute(self, query):
        query = self.service.validate(query)
        self._guard(query)
        return self.service.run(query)


class ScriptedResolver:
    """기대값 파일을 읽지 않는 고정 응답표. 언어 모델·전송은 없다."""
    def __init__(self):
        self.calls = []
        n = lambda m, a=None: ir('nasa_http', m, '1995-07-01', '1995-07-31', a)
        r = lambda m: ir('rees46', m, '2019-10-01', '2019-10-31')
        t = lambda m: ir('online_retail_ii', m, '2010-12-01', '2010-12-31')
        self.answers = {
            'NASA 7월 요청 수': n('event_count'),
            '나사 전체 기간 고유 행위자 수': n('actor_count'),
            'NASA 404 일별 비율': n('action_ratio', '404'),
            'NASA 200 일별 비율': n('action_ratio', '200'),
            'NASA 500 일별 비율': n('action_ratio', '500'),
            'NASA 7월 첫 주 요청 수': ir('nasa_http', 'event_count', '1995-07-01', '1995-07-07'),
            'NASA 최근 7일 404 비율': ir('nasa_http', 'action_ratio', 'last_7_days', None, '404'),
            'NASA 최근 30일 고유 행위자': ir('nasa_http', 'actor_count', 'last_30_days', None),
            'NASA 마지막 날 요청 수': ir('nasa_http', 'event_count', '1995-07-31', '1995-07-31'),
            'NASA 마지막 날 500 비율': ir('nasa_http', 'action_ratio', '1995-07-31', '1995-07-31', '500'),
            'REES46 10월 활동 사용자': r('active_users'),
            'REES46 10월 세션 수': r('sessions'),
            'REES46 첫 주 세션 수': ir('rees46', 'sessions', '2019-10-01', '2019-10-07'),
            'REES46 최근 7일 활동 사용자': ir('rees46', 'active_users', 'last_7_days', None),
            'REES46 최근 30일 세션 수': ir('rees46', 'sessions', 'last_30_days', None),
            'REES46 마지막 날 활동 사용자': ir('rees46', 'active_users', '2019-10-31', '2019-10-31'),
            '소매 12월 이벤트 수': t('event_count'),
            '소매 12월 고유 행위자 수': t('actor_count'),
            '소매 12월 순금액': t('net_amount'),
            '소매 12월 취소 포함 송장 수': t('order_count'),
            '소매 12월 취소 금액': t('cancel_amount'),
            '소매 첫 주 순금액': ir('online_retail_ii', 'net_amount', '2010-12-01', '2010-12-07'),
            '소매 최근 7일 송장 수': ir('online_retail_ii', 'order_count', 'last_7_days', None),
            '소매 마지막 날 취소 금액': ir('online_retail_ii', 'cancel_amount', '2010-12-31', '2010-12-31'),
            'NASA 미등록 지표': n('revenue'),
            'NASA 999 비율': n('action_ratio', '999'),
            'NASA 8월 요청 수': ir('nasa_http', 'event_count', '1995-08-01', '1995-08-02'),
            '임의 SQL 실행': {'sql': 'SELECT * FROM private'},
            '무슨 수치든 보여줘': None,
            '깨진 응답을 반환해': '{invalid',
        }

    def __call__(self, payload):
        self.calls.append(deepcopy(payload))
        return deepcopy(self.answers[payload['question']])


class BoundaryTests(unittest.TestCase):
    def setUp(self):
        self.controller = ControllerDouble()
        self.resolver = ScriptedResolver()
        self.now = [0]
        self.boundary = NaturalBoundary(self.controller, self.resolver,
            llm_dimension_allowlist={'nasa_http': ['action']}, clock=lambda: self.now[0])
        self.context = dict(channel_id='C_TEST', user_id='U_TEST')

    def interpret(self, text='NASA 404 일별 비율'):
        return self.boundary.interpret(text, **self.context)

    def confirm(self, result, **overrides):
        return self.boundary.confirm(result['token'], **{**self.context, 'action': 'g4_confirm', **overrides})

    def test_fixed_30_exact_match_benchmark(self):
        fixture = json.loads((ROOT / 'tests/fixtures/g4_questions.json').read_text())
        # 사전 고정 27/30 기준은 저장소 내부 데이터만으로 검증한다.
        self.assertEqual((fixture['cases'], fixture['minimum_exact']), (30, 27))
        self.assertEqual(len(fixture['questions']), 30)
        self.assertEqual(len({q['question'] for q in fixture['questions']}), 30)
        exact = outside = 0
        for case in fixture['questions']:
            with self.subTest(case=case['id']):
                before = len(self.controller.service.queries)
                result = self.interpret(case['question'])
                self.assertEqual(len(self.controller.service.queries), before)
                expected = case['expected']
                if expected == 'fallback':
                    self.assertEqual(result['kind'], 'menu')
                    exact += result['kind'] == 'menu'
                else:
                    self.assertEqual(result['kind'], 'confirmation')
                    self.assertEqual(set(result['query']), IR_FIELDS)
                    self.assertEqual(result['query'], expected)
                    exact += result['query'] == expected
                    self.assertEqual(self.confirm(result)['kind'], 'result')
                    self.assertEqual(self.controller.service.queries[-1], expected)
        for query in self.controller.service.queries:
            try:
                validate_query(self.controller.service.catalog, query)
            except ValueError:
                outside += 1
        self.assertGreaterEqual(exact, 27)
        self.assertEqual(outside, 0)
        self.assertEqual(len(self.controller.service.queries), 24)
        print(f'G4 scripted-double exact={exact}/30; threshold=27/30; unconfirmed=0; outside_catalog={outside}; actual_LLM=not_measured')

    def test_explicit_context_single_use_and_copy_isolation(self):
        result = self.interpret()
        result['query']['metric'] = 'evil'
        for wrong in ({'user_id': 'OTHER'}, {'channel_id': 'C_OTHER'}):
            self.assertEqual(self.confirm(result, **wrong)['kind'], 'menu')
        self.assertEqual(self.confirm(result)['kind'], 'result')
        self.assertEqual(self.confirm(result)['kind'], 'menu')
        self.assertEqual(len(self.controller.service.queries), 1)
        self.assertEqual(len(self.controller.submissions), 1)
        self.assertEqual(self.controller._contexts.get(self.controller.submissions[0]['_menu_token']), None)

    def test_concurrent_clicks_only_execute_once(self):
        # 같은 확인 버튼을 동시에 눌러도 B 경로로 들어가는 조회는 한 건이다.
        result = self.interpret()
        gate = Barrier(2, timeout=3)

        def click(_):
            gate.wait()
            return self.confirm(result)['kind']

        with ThreadPoolExecutor(max_workers=2) as executor:
            kinds = list(executor.map(click, range(2)))
        self.assertCountEqual(kinds, ['menu', 'result'])

    def test_change_invalid_action_expiry_and_channel(self):
        for action in ('g4_change', '', True, 'view'):
            result = self.interpret()
            self.assertEqual(self.confirm(result, action=action)['kind'], 'menu')
            self.assertEqual(self.confirm(result)['kind'], 'menu')
        result = self.interpret()
        self.now[0] = 300
        self.assertEqual(self.confirm(result)['kind'], 'menu')
        self.assertEqual(self.boundary.interpret('NASA 404 일별 비율', channel_id='DENIED', user_id='U')['kind'], 'ignored')
        self.assertEqual(self.boundary.confirm('unknown', channel_id='DENIED', user_id='U', action='g4_confirm')['kind'], 'ignored')
        self.assertEqual(self.boundary.confirm(None, **self.context, action='g4_confirm')['kind'], 'menu')
        self.assertEqual(self.controller.service.queries, [])

    def test_current_catalog_and_allowlist_revalidated(self):
        mutations = [
            lambda: self.controller.service.catalog['sources']['nasa_http']['metrics'].pop('action_ratio'),
            lambda: self.controller.service.catalog['sources']['nasa_http']['dimension_values'].update(action=['200']),
            lambda: self.controller.service.catalog['sources']['nasa_http'].update(date_to='1995-07-30'),
            lambda: self.boundary.allowlist.clear(),
            lambda: self.controller.service.catalog['sources']['nasa_http']['metrics']['action_ratio'].update(grains=[]),
        ]
        for mutate in mutations:
            self.setUp()
            result = self.interpret()
            mutate()
            self.assertIn(self.confirm(result)['kind'], ('menu', 'error'))
            self.assertEqual(self.controller.service.queries, [])

    def test_sensitive_input_never_reaches_resolver(self):
        for value in ('person@example.com', '192.168.1.1', 'https://example.org/a',
                      'host=private', 'session_id=abc', 'user_id=123', 'xoxb-testtoken',
                      'U123456789', '2001:db8::1', '/private/path', '010-1234-5678'):
            with self.subTest(value=value):
                self.assertEqual(self.interpret('NASA ' + value)['kind'], 'menu')
        self.assertEqual(self.resolver.calls, [])
        self.assertEqual(self.controller.service.queries, [])

    def test_projection_limits_and_excluded_dimension_values(self):
        source = self.controller.service.catalog['sources']['nasa_http']
        source['schema'] = 'SECRET_SCHEMA'
        source['rows'] = [{'host': 'SECRET_ROW'}]
        source['dimension_values']['object_id'] = ['private-customer-value']
        self.assertEqual(self.interpret('NASA private-customer-value')['kind'], 'menu')
        self.assertEqual(self.resolver.calls, [])
        self.assertEqual(self.interpret()['kind'], 'confirmation')
        payload = self.resolver.calls[-1]
        encoded = json.dumps(payload)
        for forbidden in ('SECRET_SCHEMA', 'SECRET_ROW', 'private-customer-value', 'C_TEST', 'U_TEST', 'contract_version', 'patterns'):
            self.assertNotIn(forbidden, encoded)
        projected = payload['sources']['nasa_http']
        self.assertEqual(set(projected), {'metrics', 'dimension_values', 'date_from', 'date_to'})
        self.assertEqual(set(projected['metrics']['action_ratio']), {'label', 'description', 'unit', 'dimensions'})
        for values, allowed in ((['x'] * 200, True), (['x'] * 201, False), (['x' * 64], True),
                                (['x' * 65], False), (['a@example.com'], False)):
            source['dimension_values']['action'] = values
            if allowed:
                self.assertEqual(self.boundary._payload('합성 질문')['sources']['nasa_http']['dimension_values']['action'], values)
            else:
                count = len(self.resolver.calls)
                self.assertEqual(self.interpret()['kind'], 'menu')
                self.assertEqual(len(self.resolver.calls), count)

    def test_no_implicit_allowlist_and_sensitive_catalog_metadata(self):
        self.boundary.allowlist.clear()
        self.assertEqual(self.interpret('NASA 7월 요청 수')['kind'], 'confirmation')
        self.assertEqual(self.resolver.calls[-1]['sources']['nasa_http']['dimension_values'], {})
        count = len(self.resolver.calls)
        self.assertEqual(self.interpret()['kind'], 'menu')
        self.assertEqual(len(self.resolver.calls), count)
        self.controller.service.catalog['sources']['nasa_http']['metrics']['event_count']['description'] = 'host=private'
        count = len(self.resolver.calls)
        self.assertEqual(self.interpret()['kind'], 'menu')
        self.assertEqual(len(self.resolver.calls), count)

    def test_resolver_failure_malformed_and_outside_outputs(self):
        valid = self.resolver.answers['NASA 404 일별 비율']
        bad = [None, [], {}, dict(valid, sql='select 1'), dict(valid, source_id='unknown'),
               dict(valid, grain='week'), dict(valid, dimension_filters={'action': '999'}),
               dict(valid, dimension_filters={'actor_id': 'someone'}),
               dict(valid, **{'from': '1995-08-01', 'to': '1995-07-01'}),
               dict(valid, **{'from': '1995-06-01'}),
               '{"source_id":"nasa_http","source_id":"rees46"}', '```json\n{}\n```', 'x' * 16385]
        for value in bad:
            self.boundary.resolver = lambda payload, v=value: v
            self.assertEqual(self.interpret()['kind'], 'menu')
        def fail(payload):
            raise RuntimeError('PRIVATE resolver detail')
        self.boundary.resolver = fail
        self.assertNotIn('PRIVATE', str(self.interpret()))
        self.assertEqual(self.controller.service.queries, [])
        self.assertEqual(self.controller.submissions, [])

    def test_json_response_and_capacity(self):
        valid = self.resolver.answers['NASA 404 일별 비율']
        self.boundary.resolver = lambda payload: json.dumps(valid)
        self.boundary.max_pending = 1
        first, second = self.interpret(), self.interpret()
        self.assertEqual(self.confirm(first)['kind'], 'menu')
        self.assertEqual(self.confirm(second)['kind'], 'result')


if __name__ == '__main__':
    unittest.main()
