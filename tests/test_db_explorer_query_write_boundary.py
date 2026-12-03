"""Prove each §12 prohibited statement stops before either database adapter."""
import pytest

from db_explorer import query_clickhouse, query_postgres


@pytest.mark.parametrize('statement', [
    'INSERT INTO fixture_demo VALUES (1)',
    'UPDATE fixture_demo SET id = 1 WHERE 1 = 0',
    'DELETE FROM fixture_demo WHERE 1 = 0',
    'TRUNCATE TABLE fixture_demo',
    'CREATE TABLE fixture_demo (id integer)',
    'DROP TABLE fixture_demo',
    'ALTER TABLE fixture_demo ADD COLUMN label text',
    'GRANT SELECT ON fixture_demo TO fixture_user',
    'COPY fixture_demo TO STDOUT',
    'SELECT id FROM fixture_demo; SELECT id FROM fixture_demo',
])
def test_prohibited_statement_never_reaches_a_database(monkeypatch, statement):
    calls = []

    def should_not_run(*args):
        calls.append(args)
        pytest.fail('prohibited statement crossed the execution boundary')

    monkeypatch.setattr(query_postgres, '_run', should_not_run)
    monkeypatch.setattr(query_clickhouse.ClickHouseClient, '_query', should_not_run)
    monkeypatch.setattr(query_clickhouse.ClickHouseClient, '_query_row_cap', lambda self: 1_000)
    clickhouse = object.__new__(query_clickhouse.ClickHouseClient)
    for result in (query_postgres.run_query(None, statement, masks={}),
                   query_clickhouse.run_query(clickhouse, statement, masks={})):
        assert (result['status'], result['reason'], result['rows']) == ('rejected', 'syntax', [])
    assert calls == []
