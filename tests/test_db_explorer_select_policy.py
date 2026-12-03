import pytest

from db_explorer.select_policy import MAX_RESULT_ROWS, ParsedSelect, SelectRejected, parse_select


ALLOWLIST = {
    ("gold_shop", "orders"): ("id", "customer_id", "total", "status"),
    ("gold_shop", "customers"): ("id", "region", "active"),
    ("gold_shop", "MixedCase"): ("Order_ID", "select"),
}


def parse(sql, **options):
    return parse_select(sql, ALLOWLIST, **options)


def test_star_is_expanded_to_ordered_unmasked_columns_and_limit():
    assert parse("SELECT * FROM GOLD_SHOP.ORDERS;") == ParsedSelect(
        'SELECT "orders"."id" AS "id", "orders"."customer_id" AS "customer_id", '
        '"orders"."total" AS "total", "orders"."status" AS "status" '
        'FROM (SELECT "id", "customer_id", "total", "status" '
        'FROM ONLY "gold_shop"."orders" AS "source row") AS "orders" LIMIT 1000',
        ("id", "customer_id", "total", "status"),
        MAX_RESULT_ROWS,
    )


def test_join_group_count_and_filter_are_rendered_from_bound_references():
    result = parse(
        "SELECT c.region, COUNT(*) AS orders_seen, count(o.total) AS with_total "
        "FROM gold_shop.orders AS o LEFT OUTER JOIN gold_shop.customers AS c "
        "ON c.id = o.customer_id AND c.active = TRUE "
        "WHERE o.total >= -2.5 AND o.status != 'can''t; close' AND o.status IS NOT NULL "
        "GROUP BY c.region ORDER BY c.region DESC LIMIT 12"
    )
    assert result.columns == ("region", "orders_seen", "with_total")
    assert result.row_limit == 12
    assert result.sql == (
        'SELECT "c"."region" AS "region", pg_catalog.count(*) AS "orders_seen", '
        'pg_catalog.count("o"."total") AS "with_total" '
        'FROM (SELECT "customer_id", "total", "status" '
        'FROM ONLY "gold_shop"."orders" AS "source row") AS "o" '
        'LEFT JOIN (SELECT "id", "region", "active" '
        'FROM ONLY "gold_shop"."customers" AS "source row") AS "c" '
        'ON "c"."id" OPERATOR(pg_catalog.=) "o"."customer_id" '
        'AND "c"."active" OPERATOR(pg_catalog.=) TRUE '
        "WHERE \"o\".\"total\" OPERATOR(pg_catalog.>=) -2.5 "
        "AND \"o\".\"status\" OPERATOR(pg_catalog.<>) 'can''t; close' "
        'AND "o"."status" IS NOT NULL GROUP BY "c"."region" ORDER BY "c"."region" DESC LIMIT 12'
    )


def test_explicit_alias_hides_original_source_name_and_quoted_case_is_exact():
    result = parse('SELECT DISTINCT m."Order_ID", m."select" AS "ORDER" '
                   'FROM gold_shop."MixedCase" AS m ORDER BY m."Order_ID"')
    assert result.columns == ("Order_ID", "ORDER")
    assert result.sql == ('SELECT DISTINCT "m"."Order_ID" AS "Order_ID", '
                          '"m"."select" AS "ORDER" FROM (SELECT "Order_ID", "select" '
                          'FROM ONLY "gold_shop"."MixedCase" AS "source row") AS "m" '
                          'ORDER BY "m"."Order_ID" ASC LIMIT 1000')
    for sql in (
        "SELECT * FROM gold_shop.MixedCase",
        'SELECT m.order_id FROM gold_shop."MixedCase" AS m',
        "SELECT orders.id FROM gold_shop.orders AS o",
    ):
        with pytest.raises(SelectRejected):
            parse(sql)


def test_ctes_export_only_their_projections_and_see_earlier_scopes():
    result = parse(
        "WITH recent AS (SELECT id AS order_id, total FROM gold_shop.orders LIMIT 20), "
        "summary AS (WITH grouped AS (SELECT order_id FROM recent WHERE total > 0) "
        "SELECT * FROM grouped) SELECT s.* FROM summary AS s LIMIT 80",
        row_cap=10,
    )
    assert result.columns == ("order_id",)
    assert result.row_limit == 10
    assert result.sql == (
        'WITH "recent" AS (SELECT "orders"."id" AS "order_id", "orders"."total" AS "total" '
        'FROM (SELECT "id", "total" FROM ONLY "gold_shop"."orders" AS "source row") AS "orders" '
        'LIMIT 20), "summary" AS (WITH "grouped" AS (SELECT "recent"."order_id" AS "order_id" '
        'FROM "recent" AS "recent" WHERE "recent"."total" OPERATOR(pg_catalog.>) 0) '
        'SELECT "grouped"."order_id" AS "order_id" FROM "grouped" AS "grouped") '
        'SELECT "s"."order_id" AS "order_id" FROM "summary" AS "s" LIMIT 10'
    )


@pytest.mark.parametrize(("suffix", "cap", "expected"), [
    ("", 25, 25),
    (" LIMIT 0", 25, 0),
    (" LIMIT 0003", 25, 3),
    (" LIMIT 25", 25, 25),
    (" LIMIT 100000000000", 25, 25),
    (" LIMIT 1001", MAX_RESULT_ROWS, MAX_RESULT_ROWS),
])
def test_row_cap_applies_to_returned_rows(suffix, cap, expected):
    result = parse("SELECT id FROM gold_shop.orders" + suffix, row_cap=cap)
    assert result.row_limit == expected
    assert result.sql.endswith(f" LIMIT {expected}")


@pytest.mark.parametrize("cap", [0, -1, 1001, True, "10", 1.0])
def test_invalid_row_cap_is_a_configuration_error(cap):
    with pytest.raises(ValueError, match="row_cap"):
        parse("SELECT * FROM gold_shop.orders", row_cap=cap)


@pytest.mark.parametrize(("sql", "code"), [
    ("SELECT id FROM orders", "relation"),
    ("SELECT id FROM other.orders", "relation"),
    ("SELECT id FROM gold_shop.unknown", "relation"),
    ("SELECT customer_email FROM gold_shop.orders", "column"),
    ("SELECT o.customer_email AS contact FROM gold_shop.orders AS o", "column"),
    ("SELECT id FROM gold_shop.orders WHERE customer_email = 'x'", "column"),
    ("SELECT id FROM gold_shop.orders ORDER BY customer_email", "column"),
    ("SELECT count(*) FROM gold_shop.orders GROUP BY customer_email", "column"),
    ("SELECT count(customer_email) FROM gold_shop.orders", "column"),
    ("SELECT orders FROM gold_shop.orders", "column"),
    ("SELECT tableoid FROM gold_shop.orders", "column"),
    ("SELECT wrong.* FROM gold_shop.orders", "column"),
    ("SELECT id FROM gold_shop.orders JOIN gold_shop.customers AS c ON orders.customer_email = c.id",
     "column"),
    ("SELECT id FROM gold_shop.orders JOIN gold_shop.customers AS c ON orders.customer_id = c.id",
     "column"),
    ("SELECT orders.id FROM gold_shop.orders JOIN gold_shop.customers AS c ON later.id = c.id "
     "JOIN gold_shop.customers AS later ON later.id = c.id", "column"),
    ("SELECT * FROM gold_shop.orders JOIN gold_shop.customers AS c ON orders.customer_id = c.id",
     "scope"),
    ("SELECT o.id AS same, o.total AS same FROM gold_shop.orders AS o", "scope"),
    ("SELECT o.id FROM gold_shop.orders AS o JOIN gold_shop.customers AS o ON o.id = o.id", "scope"),
    ("WITH x AS (SELECT id FROM gold_shop.orders) SELECT total FROM x", "column"),
    ("WITH x AS (SELECT customer_email AS id FROM gold_shop.orders) SELECT id FROM x", "column"),
    ("WITH x AS (SELECT y.id FROM y), y AS (SELECT id FROM gold_shop.orders) SELECT id FROM x",
     "relation"),
    ("WITH x AS (SELECT id FROM x) SELECT id FROM x", "relation"),
    ("WITH x AS (SELECT id FROM gold_shop.orders), x AS (SELECT id FROM gold_shop.orders) "
     "SELECT id FROM x", "scope"),
    ("WITH x AS (SELECT id FROM gold_shop.orders), y AS (WITH x AS (SELECT id FROM gold_shop.orders) "
     "SELECT id FROM x) SELECT id FROM y", "scope"),
    ("WITH x AS (WITH y AS (SELECT id FROM gold_shop.orders) SELECT id FROM y), "
     "y AS (SELECT id FROM gold_shop.orders) SELECT id FROM x", "scope"),
    ("WITH x AS (SELECT id FROM gold_shop.orders AS x) SELECT id FROM x", "scope"),
    ("WITH orders AS (SELECT id FROM gold_shop.orders) SELECT id FROM orders", "scope"),
    ("WITH x AS (WITH y AS (SELECT id FROM gold_shop.orders) SELECT id FROM y) SELECT id FROM y",
     "relation"),
])
def test_rejects_unapproved_identifiers_and_scope_conflicts(sql, code):
    with pytest.raises(SelectRejected) as error:
        parse(sql)
    assert error.value.code == code
    assert str(error.value) == error.value.detail


def test_unqualified_column_is_canonicalized_to_the_binding_that_permits_it():
    result = parse(
        "SELECT total FROM gold_shop.orders AS o "
        "JOIN gold_shop.customers AS c ON c.id = o.customer_id"
    )
    assert result.sql.startswith('SELECT "o"."total" AS "total"')


def test_count_star_keeps_row_cardinality_without_reading_named_columns():
    assert parse("SELECT count(*) FROM gold_shop.orders").sql == (
        'SELECT pg_catalog.count(*) AS "count" '
        'FROM (SELECT 1 FROM ONLY "gold_shop"."orders" AS "source row") AS "orders" LIMIT 1000'
    )


def test_source_projection_includes_ordering_columns_that_are_not_returned():
    assert parse("SELECT id FROM gold_shop.orders ORDER BY total").sql == (
        'SELECT "orders"."id" AS "id" '
        'FROM (SELECT "id", "total" FROM ONLY "gold_shop"."orders" AS "source row") AS "orders" '
        'ORDER BY "orders"."total" ASC LIMIT 1000'
    )


@pytest.mark.parametrize("sql", [
    "INSERT INTO gold_shop.orders VALUES (1)",
    "UPDATE gold_shop.orders SET total = 0",
    "DELETE FROM gold_shop.orders",
    "CREATE TABLE t (n int)",
    "DROP TABLE gold_shop.orders",
    "ALTER TABLE gold_shop.orders ADD COLUMN n int",
    "GRANT SELECT ON gold_shop.orders TO public",
    "SET search_path = public",
    "CALL refresh()",
    "COPY (SELECT id FROM gold_shop.orders) TO STDOUT",
    "EXPLAIN SELECT id FROM gold_shop.orders",
    "SELECT id INTO TEMP TABLE dumped FROM gold_shop.orders",
    "SELECT id FROM gold_shop.orders FOR UPDATE",
    "SELECT id FROM gold_shop.orders FOR NO KEY UPDATE",
    "SELECT id FROM gold_shop.orders FOR SHARE",
    "SELECT id FROM gold_shop.orders FOR KEY SHARE",
    "SELECT id FROM gold_shop.orders; SELECT id FROM gold_shop.orders",
    "SELECT id FROM gold_shop.orders;;",
    "SELECT id FROM gold_shop.orders -- comment",
    "SELECT id /* comment */ FROM gold_shop.orders",
    "WITH x AS (DELETE FROM gold_shop.orders RETURNING id) SELECT id FROM x",
    "WITH x AS (SELECT id FROM gold_shop.orders FOR UPDATE) SELECT id FROM x",
    "WITH RECURSIVE x AS (SELECT id FROM x) SELECT id FROM x",
    "WITH x(id) AS (SELECT id FROM gold_shop.orders) SELECT id FROM x",
    "WITH x AS MATERIALIZED (SELECT id FROM gold_shop.orders) SELECT id FROM x",
    "SELECT pg_sleep(id) FROM gold_shop.orders",
    "SELECT pg_catalog.pg_read_file(status) FROM gold_shop.orders",
    "SELECT sum(total) FROM gold_shop.orders",
    "SELECT count(DISTINCT id) FROM gold_shop.orders",
    "SELECT count(*) FILTER (WHERE id = 1) FROM gold_shop.orders",
    "SELECT count(*) OVER () FROM gold_shop.orders",
    "SELECT id FROM dblink('x', 'y')",
    "SELECT id FROM gold_shop.orders WHERE id OPERATOR(public.=) 1",
    "SELECT id FROM gold_shop.orders WHERE id = random()",
    "SELECT id::text FROM gold_shop.orders",
    "SELECT (SELECT id FROM gold_shop.orders) FROM gold_shop.orders",
    "SELECT id FROM (SELECT id FROM gold_shop.orders) AS o",
    "SELECT id FROM gold_shop.orders WHERE id = 1 OR id = 2",
    "SELECT id FROM gold_shop.orders WHERE id = 1AND total = 2",
    "SELECT id FROM gold_shop.orders WHERE id = 1e2",
    "SELECT id FROM gold_shop.orders WHERE status = E'closed'",
    "SELECT id FROM gold_shop.orders WHERE status = 'bad\\value'",
    "SELECT id FROM gold_shop.orders WHERE status = $$closed$$",
    "SELECT id FROM gold_shop.orders WHERE id = $1",
    "SELECT id FROM gold_shop.orders NATURAL JOIN gold_shop.customers",
    "SELECT id FROM gold_shop.orders JOIN gold_shop.customers USING (id)",
    "SELECT id FROM gold_shop.orders TABLESAMPLE SYSTEM (1)",
    "SELECT id FROM gold_shop.orders*",
    "SELECT id FROM gold_shop.orders UNION SELECT id FROM gold_shop.customers",
    "SELECT id FROM gold_shop.orders ORDER BY 1",
    "SELECT id FROM gold_shop.orders LIMIT ALL",
    "SELECT id FROM gold_shop.orders LIMIT 1.5",
    "SELECT id FROM gold_shop.orders LIMIT -1",
    "SELECT id FROM gold_shop.orders LIMIT (5)",
    "SELECT id FROM gold_shop.orders LIMIT 5 OFFSET 1",
    "SELECT id FROM gold_shop.orders FETCH FIRST 5 ROWS WITH TIES",
    "SELECT 1",
    'SELECT "일" FROM gold_shop.orders',
    f"SELECT {'x' * 64} FROM gold_shop.orders",
    "SELECT id FROM gold_shop.orders\x00",
    b"SELECT id FROM gold_shop.orders",
])
def test_rejects_unsupported_postgresql_forms(sql):
    with pytest.raises(SelectRejected) as error:
        parse(sql)
    assert error.value.code == "syntax"


@pytest.mark.parametrize("allowlist", [
    {"gold_shop.orders": ("id",)},
    {("pg_temp", "orders"): ("id",)},
    {("information_schema", "orders"): ("id",)},
    {("gold_shop", "orders"): "id"},
    {("gold_shop", "orders"): ("id", "id")},
    {("gold_shop", "orders"): ("id", "ctid")},
    {("gold_shop", "orders"): ('id"x',)},
])
def test_invalid_allowlist_is_a_configuration_error(allowlist):
    with pytest.raises(ValueError, match="allowlist"):
        parse_select("SELECT * FROM gold_shop.orders", allowlist)


def test_caps_input_length_token_count_cte_depth_and_wildcard_size():
    nested = "SELECT id FROM gold_shop.orders"
    for index in range(5):
        nested = f"WITH c{index} AS ({nested}) SELECT id FROM c{index}"
    for sql in (" " * 8193, "SELECT " + "id," * 520 + "id FROM gold_shop.orders", nested):
        with pytest.raises(SelectRejected, match="grammar"):
            parse(sql)
    with pytest.raises(SelectRejected, match="column count"):
        parse_select("SELECT * FROM gold_shop.wide",
                     {("gold_shop", "wide"): tuple(f"col{i}" for i in range(257))})
