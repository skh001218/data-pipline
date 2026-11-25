"""합성 데이터 전용 검증. 실행 예: python -I -B 파일 --baseline SQL --report JSON."""
import argparse
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
import hashlib
import json
import re
from pathlib import Path
import sys
import unittest

import duckdb
from jinja2 import Environment, StrictUndefined

COLUMNS = ['session_start_date', 'category_key', 'category_id_missing', 'session_scope',
           'view_reach', 'cart_reach', 'purchase_reach', 'cart_per_view_rate',
           'purchase_per_cart_rate', 'metrics_rule_version', 'data_origin']
DAY = date(2026, 1, 1)
BASE_TIME = datetime(2026, 1, 1)
ARGS = None
OBSERVATIONS = []


def session(key='s', status='final', day=DAY, origin='real'):
    return (key, day, status, origin)


def event(kind, tick, category='c', product='p', key='s', source='1', origin='real'):
    return (key, category, product, kind,
            None if tick is None else BASE_TIME + timedelta(seconds=tick), source, origin)


def normalize(value):
    # 공백뿐인 문자열만 NULL로 보고 정상 문자열은 앞뒤 공백까지 보존한다.
    return None if value is None or re.fullmatch(r'\s*', value, flags=re.ASCII) else value


def reference(sessions, events):
    # SQL 윈도 표현을 사용하지 않고 대표 조회부터 순서대로 도달을 계산한다.
    joined = [(s, e) for s in sessions for e in events
              if s[0] == e[0] and s[0] is not None and s[3] == e[6] == 'real']
    axes = {(s[1], normalize(e[1])) for s, e in joined}
    groups = defaultdict(list)
    for s, e in joined:
        if e[2] is not None:
            groups[(s[0], e[2])].append((s, e))
    counts = defaultdict(lambda: [0, 0, 0])
    for rows in groups.values():
        views = [(s, e) for s, e in rows if e[3] == 'view']
        if not views:
            continue
        s, view = min(views, key=lambda x: (x[1][4] is None, x[1][4] or BASE_TIME,
                                           x[1][5] is None, x[1][5] or ''))
        carts = [e[4] for _, e in rows if e[3] == 'cart' and e[4] is not None
                 and view[4] is not None and e[4] > view[4]]
        cart = min(carts) if carts else None
        buys = [e[4] for _, e in rows if e[3] == 'purchase' and e[4] is not None
                and cart is not None and e[4] > cart]
        for scope in ('final', 'all_states'):
            if scope == 'final' and s[2] != 'final':
                continue
            value = counts[(s[1], normalize(view[1]), scope)]
            for i, reached in enumerate((True, cart is not None, bool(buys))):
                value[i] += int(reached)
    result = []
    for day, category in axes:
        for scope in ('final', 'all_states'):
            v, c, p = counts[(day, category, scope)]
            result.append((day, category if category is not None else '__missing_category_id__',
                           category is None, scope, v, c, p, c / v if v else None,
                           p / c if c else None, 'v1', 'real'))
    return Counter(result)


def render(path):
    # 운영 프로젝트 import 또는 매크로 로더 없이 세 이름만 명시적으로 제공한다.
    env = Environment(undefined=StrictUndefined)
    def ref(name):
        if name not in ('fct_sessions', 'fct_events'):
            raise ValueError('허용되지 않은 ref: ' + name)
        return name
    nullable = env.from_string(ARGS.nullable_macro.read_text()).module.stage2_nullable
    return env.from_string(path.read_text()).render(
        config=lambda **kwargs: '', ref=ref, stage2_nullable=nullable)


def catalog(db):
    return (db.execute('select schema_name, table_name from duckdb_tables() order by 1,2').fetchall(),
            db.execute('select schema_name, table_name, index_name from duckdb_indexes() order by 1,2,3').fetchall())


class OrderedFunnelTests(unittest.TestCase):
    def setUp(self):
        # 원본·후보·macro가 명시된 standalone 실행만 허용하고 기본 발견은 안전하게 건너뛴다.
        if ARGS is None:
            self.skipTest('standalone fixture: supply --baseline, --candidate and --nullable-macro')

    def check_fixture(self, name, sessions, events, explicit=None):
        expected = reference(sessions, events)
        if explicit is not None:
            self.assertEqual(expected, Counter(explicit), '독립 참조의 명시 기댓값')
        with duckdb.connect(':memory:') as db:
            db.execute('create table fct_sessions(session_key varchar, session_start_date date, session_status varchar, data_origin varchar)')
            db.execute('create table fct_events(session_key varchar, category_id varchar, product_id varchar, event_type varchar, event_ts_utc timestamp, source_event_id varchar, data_origin varchar)')
            if sessions:
                db.executemany('insert into fct_sessions values (?, ?, ?, ?)', sessions)
            if events:
                db.executemany('insert into fct_events values (?, ?, ?, ?, ?, ?, ?)', events)
            before = catalog(db)
            self.assertEqual(before, ([('main', 'fct_events'), ('main', 'fct_sessions')], []))
            baseline = db.execute(render(ARGS.baseline))
            self.assertEqual([c[0] for c in baseline.description], COLUMNS)
            original = Counter(baseline.fetchall())
            self.assertEqual(original, expected, name + ': baseline vs 독립 참조')
            self.assertEqual(catalog(db), before)
            if ARGS.candidate:
                candidate = db.execute(render(ARGS.candidate))
                self.assertEqual([c[0] for c in candidate.description], COLUMNS)
                self.assertEqual(Counter(candidate.fetchall()), original, name + ': 전체 행 Counter')
                self.assertEqual(catalog(db), before, name + ': 물리 table/index 목록')
            OBSERVATIONS.append({'case': name, 'output_rows': sum(expected.values()),
                                 'baseline_reference_equal': True,
                                 'candidate_equal': True if ARGS.candidate else None,
                                 'physical_catalog_unchanged': True})

    def test_null_sentinel_blank_categories(self):
        categories = [None, '__missing_category_id__', '', '   ', ' c ', '\t\n', 'c', '\t c\n']
        # 같은 category_key라도 NULL 여부가 다르면 별도 행이어야 한다.
        expected = [(DAY, key, missing, scope, count, 0, 0, 0.0, None, 'v1', 'real')
                    for key, missing, count in [('__missing_category_id__', True, 4),
                                                ('__missing_category_id__', False, 1),
                                                (' c ', False, 1), ('c', False, 1),
                                                ('\t c\n', False, 1)]
                    for scope in ('final', 'all_states')]
        self.check_fixture('null_sentinel_blank', [session()],
                           [event('view', 1, c, 'p' + str(i)) for i, c in enumerate(categories)],
                           explicit=expected)

    def test_view_tie_source_and_category(self):
        self.check_fixture('view_tie', [session()], [event('view', 1, 'z', source='02'),
                           event('view', 1, 'winner', source='01'), event('view', 1, 'null_id', source=None),
                           event('cart', 2, 'cart_axis'), event('purchase', 3, 'purchase_axis')])

    def test_cart_view_cart_purchase(self):
        self.check_fixture('cart_view_cart_purchase', [session()], [event('cart', 0), event('view', 1),
                           event('cart', 2), event('purchase', 3), event('cart', 4)])

    def test_strict_simultaneous_rejection(self):
        for name, rows in [('same_view_cart', [event('view', 1), event('cart', 1), event('purchase', 2)]),
                           ('same_cart_purchase', [event('view', 1), event('cart', 2), event('purchase', 2)])]:
            with self.subTest(case=name):
                self.check_fixture(name, [session()], rows)

    def test_no_view_and_null_product_axes(self):
        self.check_fixture('zero_axes', [session()], [event('cart', 1, 'no_view'),
                           event('purchase', 2, None, None), event('view', 1, 'null_product', None),
                           event('other', 1, 'other')])

    def test_final_pending_scopes(self):
        self.check_fixture('final_pending', [session(), session('pending', 'pending')],
                           [event(k, i, key=s) for s in ('s', 'pending')
                            for i, k in enumerate(('view', 'cart', 'purchase'))])

    def test_empty_aggregates(self):
        self.check_fixture('empty', [], [], explicit=[])
        self.check_fixture('sessions_without_events', [session()], [], explicit=[])

    def test_multiple_sessions_products_dates_and_origin(self):
        self.check_fixture('multi_scope_origin', [session(), session('s2'), session('s3', day=date(2026, 1, 2)),
                           session('fake', origin='synthetic')],
                           [event(k, i, key=s, product=p) for s in ('s', 's2', 's3', 'fake')
                            for p in ('p', 'q') for i, k in enumerate(('view', 'cart', 'purchase'))]
                           + [event('view', 0, 'ignored', origin='synthetic')])

    def test_null_timestamp(self):
        self.check_fixture('null_timestamp', [session()], [event('view', None, 'null_view'),
                           event('cart', 2), event('purchase', 3), event('view', 1, 'valid', 'q'),
                           event('cart', None, product='q'), event('purchase', 2, product='q')])

    def test_fractional_rates(self):
        expected = [(DAY, 'c', False, scope, 3, 2, 1, 2 / 3, 0.5, 'v1', 'real')
                    for scope in ('final', 'all_states')]
        self.check_fixture('fractional_rates', [session()],
                           [event('view', 1, product=p) for p in ('p', 'q', 'r')]
                           + [event('cart', 2, product=p) for p in ('p', 'q')]
                           + [event('purchase', 3)], explicit=expected)

    def test_full_join_unmatched_and_duplicate_stages(self):
        # FULL 양쪽의 미매칭 키는 축을 보존하고 같은 키의 중복 도달은 한 번만 센다.
        expected = [(DAY, category, False, scope, v, c, p,
                     c / v if v else None, p / c if c else None, 'v1', 'real')
                    for category, v, c, p in [('cart_only', 0, 0, 0),
                                              ('purchase_only', 0, 0, 0),
                                              ('view_only', 1, 0, 0),
                                              ('mixed', 1, 1, 1)]
                    for scope in ('final', 'all_states')]
        self.check_fixture('full_join_unmatched_and_duplicate_stages', [session()],
                           [event('cart', 2, 'cart_only', 'cart_only'),
                            event('purchase', 3, 'purchase_only', 'purchase_only'),
                            event('view', 1, 'view_only', 'view_only'),
                            event('view', 1, 'mixed', 'mixed')]
                           + [event('cart', tick, 'mixed', 'mixed', source=str(i))
                              for i, tick in enumerate((1, 2, 2, 3))]
                           + [event('purchase', tick, 'mixed', 'mixed', source=str(i))
                              for i, tick in enumerate((2, 2, 3, 3, 4))],
                           explicit=expected)

    def test_explicit_full_row_contract(self):
        expected = [(DAY, 'c', False, scope, 1, 1, 1, 1.0, 1.0, 'v1', 'real')
                    for scope in ('final', 'all_states')]
        self.check_fixture('explicit_contract', [session()],
                           [event('view', 1), event('cart', 2), event('purchase', 3)], explicit=expected)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline', type=Path, required=True)
    parser.add_argument('--candidate', type=Path)
    parser.add_argument('--nullable-macro', type=Path, required=True)
    parser.add_argument('--report', type=Path, required=True)
    ARGS = parser.parse_args()
    paths = [ARGS.baseline, ARGS.nullable_macro] + ([ARGS.candidate] if ARGS.candidate else [])
    before = {str(p.resolve()): digest(p) for p in paths}
    result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(OrderedFunnelTests))
    after = {str(p.resolve()): digest(p) for p in paths}
    report = {'methods_run': result.testsRun, 'fixture_cases_passed': len(OBSERVATIONS),
              'failures': [(str(t), text) for t, text in result.failures],
              'errors': [(str(t), text) for t, text in result.errors],
              'observations': OBSERVATIONS, 'source_sha256_before': before,
              'source_sha256_after': after, 'source_changes': 0 if before == after else 'detected',
              'candidate_verified': bool(ARGS.candidate) and result.wasSuccessful(),
              'stage2_nullable_definition': ARGS.nullable_macro.read_text(),
              'nullable_macro_sha256': digest(ARGS.nullable_macro),
              'duckdb_version': duckdb.__version__,
              'limitations': '실제 public 매크로를 합성 DuckDB에서 검증; 실제 PostgreSQL·성능·85 native 검사 미검증',
              'exit_code': 0 if result.wasSuccessful() and before == after else 1}
    ARGS.report.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
    sys.exit(report['exit_code'])
