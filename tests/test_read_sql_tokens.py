"""Regression tests for the shared envelope through both SQL policy entry points."""

import pytest

from db_explorer.select_policy import SelectRejected, parse_select as parse_postgres
from nl_mart.sql_allowlist import SqlRejected, parse_select as parse_sqlite


_RELATIONS = {("gold", "orders"): ("order_id", "status")}
_SQLITE = "SELECT order_id AS id FROM orders"
_POSTGRES = "SELECT order_id AS id FROM gold.orders"


def _sqlite(sql):
    return parse_sqlite(sql.encode("ascii"))


def _postgres(sql):
    return parse_postgres(sql, _RELATIONS)


@pytest.mark.parametrize("parse, rejected, body", [
    (_sqlite, SqlRejected, _SQLITE),
    (_postgres, SelectRejected, _POSTGRES),
])
def test_single_statement_envelope(parse, rejected, body):
    query = f"WiTh a AS ({body}), b AS (SELECT id AS id FROM a) SELECT id AS id FROM b"
    assert parse(query).columns == ("id",)
    assert parse(query + " ;\t\n") == parse(query)
    for text in (query + ";;", query + "; " + body, query.replace("a AS (", "a AS (;")):
        with pytest.raises(rejected) as error:
            parse(text)
        assert error.value.code == "syntax"


@pytest.mark.parametrize("parse, rejected, body, max_length, max_token_query", [
    (_sqlite, SqlRejected, _SQLITE, 4096,
     "SELECT order_id" + " + 1" * 253 + " AS id FROM orders"),
    (_postgres, SelectRejected, _POSTGRES, 8192,
     "SELECT order_id FROM gold.orders WHERE order_id = 1"
     + " AND order_id = 1" * 253 + " LIMIT 1"),
])
def test_length_and_token_limits(parse, rejected, body, max_length, max_token_query):
    assert parse(body.ljust(max_length)) == parse(body)
    assert parse(max_token_query).columns
    for text in (body.ljust(max_length + 1), max_token_query + ";"):
        with pytest.raises(rejected) as error:
            parse(text)
        assert error.value.code == "syntax"


def test_engine_specific_inputs_and_lexing():
    with pytest.raises(SqlRejected) as sqlite_error:
        parse_sqlite(_SQLITE)
    with pytest.raises(SelectRejected) as postgres_error:
        parse_postgres(_POSTGRES.encode("ascii"), _RELATIONS)
    assert sqlite_error.value.code == postgres_error.value.code == "syntax"

    assert _sqlite(_SQLITE + " WHERE status = 'MiXeD'").columns == ("id",)
    quoted = """SELECT "order_id" AS "ID" FROM gold.orders WHERE status != 'MiXeD; ok'"""
    parsed = _postgres(quoted)
    assert parsed.columns == ("ID",)
    assert "OPERATOR(pg_catalog.<>) 'MiXeD; ok'" in parsed.sql
    with pytest.raises(SqlRejected) as error:
        _sqlite(_SQLITE + " WHERE status = 'MiXeD; ok'")
    assert error.value.code == "syntax"


def test_cte_limits_keep_their_dialect_specific_shape():
    declarations = ", ".join(f"c{i} AS ({_SQLITE})" for i in range(4))
    assert _sqlite(f"WITH {declarations.rsplit(', ', 1)[0]} SELECT id AS id FROM c2").columns == ("id",)
    with pytest.raises(SqlRejected) as error:
        _sqlite(f"WITH {declarations} SELECT id AS id FROM c3")
    assert error.value.code == "syntax"

    nested = "WITH a AS (WITH b AS ({}) SELECT id AS id FROM b) SELECT id AS id FROM a"
    assert _postgres(nested.format(_POSTGRES)).columns == ("id",)
    with pytest.raises(SqlRejected) as error:
        _sqlite(nested.format(_SQLITE))
    assert error.value.code == "syntax"
