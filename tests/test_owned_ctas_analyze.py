"""실제 macro를 렌더링하고 합성 메모리 자료로 순서·범위·동등성을 검사한다."""
from collections import Counter
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
import unittest

import duckdb
from jinja2 import Environment, StrictUndefined


ROOT = Path(__file__).resolve().parents[1]
MACRO = ROOT / 'dbt/stage2/macros/stage2_fixture_table.sql'
# 외부 보관 경로 없이 원본 10행과 고정 SHA로 기준을 보존한다.
BASELINE_SHA256 = 'bd7443e12284469dff489f06974eb0871d4a508bc23e785239fa41072fbce9c0'
BASELINE_MACRO = '''{% materialization stage2_fixture_table, adapter='postgres' %}
    {# 신규 팩트 테이블만 생성한다. 같은 이름의 객체가 있으면 생성이 실패한다. #}
    {% set target_relation = this.incorporate(type='table') %}
    {% call statement('main') %}
        create table {{ target_relation }} as
        {{ sql }}
    {% endcall %}
    {% do adapter.commit() %}
    {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}
'''
WORK = 't2_0123456789abcdef0123456789abcdef'


class Relation:
    def __init__(self, schema=WORK, identifier='dim_user'):
        self.schema, self.identifier = schema, identifier

    def incorporate(self, **kwargs):
        assert kwargs == {'type': 'table'}
        return self

    def __str__(self):
        return '.'.join('"' + value.replace('"', '""') + '"'
                        for value in (self.schema, self.identifier))


def render(relation=None, sql='select 1 as id', execute=None, macro=MACRO, events=None):
    # dbt 전용 materialization 외곽 태그만 Jinja macro로 바꾼다. 본문은 원문 그대로다.
    source = (macro if isinstance(macro, str) else macro.read_text()).replace(
        "{% materialization stage2_fixture_table, adapter='postgres' %}",
        '{% macro run_materialization() %}',
    ).replace('{% endmaterialization %}', '{% endmacro %}')
    events = [] if events is None else events
    returned = []

    def statement(name, caller=None, **kwargs):
        query = caller().strip()
        events.append(query)
        if execute:
            execute(name, query)
        return ''

    def compiler_error(message):
        raise ValueError(message)

    env = Environment(extensions=['jinja2.ext.do'], undefined=StrictUndefined)
    env.globals.update(
        this=relation if relation is not None else Relation(), sql=sql, statement=statement,
        adapter=SimpleNamespace(commit=lambda: events.append('COMMIT')),
        exceptions=SimpleNamespace(raise_compiler_error=compiler_error),
        **{'return': lambda result: returned.append(result) or ''},
    )
    env.from_string(source).module.run_materialization()
    return events, returned


class OwnedCtasAnalyze(unittest.TestCase):
    def test_ctas_analyze_commit_same_relation(self):
        relation = Relation(identifier='새 "테이블')
        events, returned = render(relation)
        self.assertEqual(events, [f'create table {relation} as\n        select 1 as id',
                                  f'analyze {relation}', 'COMMIT'])
        self.assertEqual(returned, [{'relations': [relation]}])

    def test_existing_fixture_names_remain_valid(self):
        # 기존 parse fixture의 짧은 이름도 유지한다. UUID만 허용하는 새 정책은 없다.
        for schema in [WORK, 't2_a7f309', 't2_work', 't2_"staging']:
            with self.subTest(schema=schema):
                events, _ = render(Relation(schema))
                self.assertEqual(len(events), 3)
                self.assertEqual(events[1], f'analyze {Relation(schema)}')

    def test_non_work_scope_has_no_statements_or_commit(self):
        for schema in ['core', 'marts', 'ops', 'lab', '', 't2_', ' t2_work',
                       't2_work ', 't2_\x00bad', 't2_' + '가' * 21, None, 42]:
            with self.subTest(schema=repr(schema)):
                executed, events = [], []
                # 예외 전 execute도 호출되지 않음을 별도로 관찰한다.
                with self.assertRaisesRegex(ValueError, '작업 스키마'):
                    render(Relation(schema), execute=lambda *args: executed.append(args), events=events)
                self.assertEqual(executed, [])
                self.assertEqual(events, [])

    def test_ctas_failure_has_no_analyze_or_commit(self):
        observed = []

        def fail(name, query):
            observed.append((name, query))
            raise RuntimeError('합성 CTAS 실패')

        with self.assertRaisesRegex(RuntimeError, 'CTAS 실패'):
            render(execute=fail)
        self.assertEqual([name for name, _ in observed], ['main'])
        # commit도 예외 이후 실행되지 않는지 adapter 이벤트를 포함해 검사한다.
        self._assert_failure_events('main', 1)

    def test_analyze_failure_has_no_commit(self):
        self._assert_failure_events('analyze', 2)

    def _assert_failure_events(self, failing_name, expected_count):
        events = []

        def fail(name, query):
            if name == failing_name:
                raise RuntimeError('합성 statement 실패')

        with self.assertRaisesRegex(RuntimeError, 'statement 실패'):
            render(execute=fail, events=events)
        self.assertEqual(len(events), expected_count)
        self.assertNotIn('COMMIT', events)

    def test_model_sql_is_unchanged(self):
        self.assertEqual(sha256(BASELINE_MACRO.encode('utf-8')).hexdigest(), BASELINE_SHA256)
        original, changed = BASELINE_MACRO, MACRO.read_text()
        start, end = "{% call statement('main') %}", '{% endcall %}'
        self.assertEqual(original.split(start)[1].split(end)[0],
                         changed.split(start)[1].split(end)[0])

    def test_memory_duckdb_all_columns_duplicates_null_and_objects(self):
        # 중복·NULL 키·일대다 조인·미매칭을 포함한 작은 독립 Python oracle이다.
        left = [(1, 'a', 10), (1, 'a', 10), (2, None, 20),
                (None, 'n', None), (3, 'z', None)]
        right = [(1, 'x'), (1, None), (2, 'y'), (None, 'ignored')]
        expected = []
        for key, label, amount in left:
            matches = [(rk, tag) for rk, tag in right if key is not None and rk == key]
            for rk, tag in matches or [(None, None)]:
                expected.append((key, label, amount, rk, tag,
                                 amount * 2 if amount is not None else None))
        sql = '''select l.k, l.label, l.amount, r.rk, r.tag, l.amount * 2 as doubled
                 from (values (1,'a',10),(1,'a',10),(2,NULL,20),
                              (NULL,'n',NULL),(3,'z',NULL)) l(k,label,amount)
                 left join (values (1,'x'),(1,NULL),(2,'y'),(NULL,'ignored')) r(rk,tag)
                 on l.k = r.rk'''
        results = []
        self.assertEqual(sha256(BASELINE_MACRO.encode('utf-8')).hexdigest(), BASELINE_SHA256)
        for macro in [BASELINE_MACRO, MACRO]:
            with duckdb.connect(':memory:', config={'memory_limit': '128MB', 'threads': '1'}) as conn:
                conn.execute(f'create schema "{WORK}"')
                snapshots = []

                def execute(name, query):
                    conn.execute(query)
                    snapshots.append(Counter(conn.execute(f'select * from {Relation()}').fetchall()))

                events, _ = render(sql=sql, execute=execute, macro=macro)
                cursor = conn.execute(f'select * from {Relation()}')
                columns = [(item[0], str(item[1])) for item in cursor.description]
                rows = Counter(cursor.fetchall())
                objects = conn.execute('''select table_schema, table_name, table_type
                    from information_schema.tables order by 1,2,3''').fetchall()
                indexes = conn.execute('select count(*) from duckdb_indexes()').fetchone()[0]
                self.assertEqual(rows, Counter(expected))
                self.assertEqual([c[0] for c in columns],
                                 ['k', 'label', 'amount', 'rk', 'tag', 'doubled'])
                self.assertTrue(all(snapshot == Counter(expected) for snapshot in snapshots))
                self.assertEqual(objects, [(WORK, 'dim_user', 'BASE TABLE')])
                self.assertEqual(indexes, 0)
                self.assertEqual(events[-1], 'COMMIT')
                results.append((columns, rows, objects, indexes))
        self.assertEqual(results[0], results[1])


if __name__ == '__main__':
    unittest.main(verbosity=2)
