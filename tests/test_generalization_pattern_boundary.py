"""합성 SQLite에서 실제 등록 키를 대조 SQL과 연결한다."""
import sqlite3

import pytest
from generalization.pattern_compare import comparison_sql
from generalization.pattern_registry import get_pattern


@pytest.mark.parametrize('pattern,keys', [
    ('top_objects', ('1995-07-02', 'synthetic-object')),
    ('session_summary', ('synthetic-session',)),
    ('ordered_funnel', ('2019-10-01', '__missing_category_id__', 0)),
    ('customer_summary', ('synthetic-customer',)),
])
def test_registry_grain_drives_identifier_free_comparison(pattern, keys):
    descriptor=get_pattern(pattern)
    assert len(keys)==len(descriptor.grain_columns)
    # 이 두 입력은 고정 조회 형태의 합성 행이며 실제 MetricFlow/DB 결과가 아니다.
    columns=', '.join((*descriptor.grain_columns, descriptor.value_column))
    fragment='SELECT '+columns+' FROM {}'
    with sqlite3.connect(':memory:') as conn:
        for table in ('observed','expected'):
            conn.execute(f'CREATE TABLE {table} ({columns})')
            conn.execute(f'INSERT INTO {table} VALUES ({", ".join("?" for _ in range(len(keys)+1))})',(*keys,7))
        sql=comparison_sql(fragment.format('observed'),fragment.format('expected'),len(descriptor.grain_columns))
        assert conn.execute(sql).fetchone()==(1,1,0,0,0,1)
        if pattern=='ordered_funnel':
            # 결측 플래그가 제거되면 이 두 카테고리를 잘못 동일시한다.
            conn.execute('UPDATE observed SET category_id_missing=1')
            assert conn.execute(sql).fetchone()==(1,1,0,0,2,0)
