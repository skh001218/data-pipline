"""Verify the standalone SELECT policy against an owned, socket-only PostgreSQL fixture."""
import pytest

from db_explorer.select_policy import SelectRejected, parse_select
from test_db_explorer_pg_catalog import reader, server  # noqa: F401


_POLICY = {('Other', 'query_fixture'): ('id', 'label')}


def test_canonical_select_reads_only_allowlisted_columns_and_enforces_bound(server, reader):
    admin, _ = server
    admin.execute('''
        CREATE TABLE "Other".query_fixture (id integer PRIMARY KEY, label text, private_value text);
        INSERT INTO "Other".query_fixture
            SELECT i, 'sample', 'fixture-private' FROM generate_series(1, 1005) AS i;
        GRANT SELECT ON "Other".query_fixture TO catalog_reader;
    ''')
    with reader.transaction():
        parsed = parse_select('SELECT * FROM "Other".query_fixture ORDER BY id', _POLICY)
        assert parsed.columns == ('id', 'label') and parsed.row_limit == 1000
        rows = reader.execute(parsed.sql).fetchall()
        expected = reader.execute('SELECT id,label FROM "Other".query_fixture ORDER BY id LIMIT 1000').fetchall()
        assert len(rows) == 1000 and rows == expected
        assert 'fixture-private' not in repr(rows)
        parsed = parse_select('WITH subset AS (SELECT id FROM "Other".query_fixture WHERE id >= 1000) '
                              'SELECT count(*) AS tally FROM subset', _POLICY)
        assert reader.execute(parsed.sql).fetchall() == [(6,)]


@pytest.mark.parametrize('statement', [
    'SELECT private_value FROM "Other".query_fixture',
    'UPDATE "Other".query_fixture SET label = \'changed\'',
    'SELECT id FROM "Other".query_fixture; SELECT id FROM "Other".query_fixture',
])
def test_rejected_text_never_crosses_execution_boundary(statement):
    calls = []

    def submit(text):
        allowed = parse_select(text, _POLICY)
        calls.append(allowed.sql)

    with pytest.raises(SelectRejected):
        submit(statement)
    assert calls == []
