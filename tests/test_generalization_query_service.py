"""G3 새 조회 경계의 실제 역할/읽기전용/행상한·닫기 연결을 최소 검증한다."""
from datetime import date
from decimal import Decimal
import pytest
from generalization.query_service import QueryService, QueryExecutionError


def test_readonly_role_bounded_rows_and_failure_close(tmp_path):
    # 외부 DB만 대역으로 둔다. 실제 psycopg SQL 객체 렌더와 서비스 순서는 실행한다.
    statements = []
    class Cursor:
        description = [('event_date',), ('value',)]
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def execute(self, statement, params=None):
            statements.append(statement if isinstance(statement, str) else statement.as_string())
        def fetchone(self): return ('g3_reader', 'on', False, False, False, False, False)
        def fetchmany(self, n): return self.rows[:n]
        rows = [(date(2019, 10, 1), Decimal('123.450000000000000000000000000001'))]
    class Transaction:
        def __enter__(self): return self
        def __exit__(self, *args): pass
    class Connection:
        closed = False
        def transaction(self): return Transaction()
        def cursor(self): return Cursor()
        def close(self): self.closed = True
    connections = []
    def connect():
        c = Connection(); connections.append(c); return c
    query = {'source_id': 'rees46', 'metric': 'sessions', 'dimension_filters': {}, 'grain': 'day', 'from': '2019-10-01', 'to': '2019-10-03'}
    catalog = {'sources': {'rees46': {'date_from': '2019-10-01', 'date_to': '2019-10-03', 'contract_version': 1, 'metrics': {'sessions': {'label': 'Sessions', 'unit': 'count', 'version': 'v1'}}}}}
    service = QueryService(catalog, connection_factory=connect, read_only_role='g3_reader', project_dir=tmp_path, profiles_dir=tmp_path,
        executable='unused-synthetic-boundary', validator=lambda c,q: dict(q),
        compiler=lambda *a,**k: {'sql': 'SELECT event_date, value FROM g3_owned.sessions', 'params': ()})
    answer = service.run(query)
    assert answer['rows'][0]['value'] == Cursor.rows[0][1]
    assert answer['data_origin'] == 'local' and len(answer['query_hash']) == 64
    assert connections[-1].closed
    assert any('SET TRANSACTION READ ONLY' in s for s in statements)
    assert any('SET LOCAL ROLE' in s for s in statements)
    assert any('statement_timeout' in s and '10s' in s for s in statements)
    Cursor.rows = Cursor.rows * 1001
    with pytest.raises(QueryExecutionError): service.run(query)
    assert connections[-1].closed
