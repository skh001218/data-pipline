"""직접 생성한 t2 객체의 식별자를 기록하고 합성 첫 게시를 대조한다."""

from decimal import Decimal
from uuid import uuid4

from psycopg import ClientCursor, sql
from psycopg.pq import TransactionStatus

from ingest.pg_first_publish import publish_first_candidate
from stage2_publish_fixture import _columns, _replacement


_MARKER = "elp-stage2-owned"
_REGISTRY = "stage2_schema_registry"
_RUN_ID = "synthetic-first-'publish"
_TABLES = {
    "ops": ("session_index",),
    "core": (
        "dim_date", "dim_time", "dim_category", "dim_user", "dim_product",
        "dim_product_attr_combo", "fct_sessions", "fct_events", "fct_orders", "fct_order_items",
    ),
    "marts": ("mart_daily_kpi", "mart_funnel_reach", "mart_funnel_ordered"),
}
_SCHEMA = """
    SELECT oid, pg_catalog.pg_get_userbyid(nspowner),
           pg_catalog.obj_description(oid, 'pg_namespace')
    FROM pg_catalog.pg_namespace WHERE nspname = %s
"""


def _name():
    return f"t2_{uuid4().hex}"


class FirstPublishFixture:
    """확인된 생성 기록만 정리 대상으로 사용한다."""

    def __init__(self, connection):
        self.connection = connection
        self.owner = connection.info.user
        self.candidate = _name()
        self.targets = {role: _name() for role in _TABLES}
        self.schemas = {}
        self.relations = {}
        self.can_cleanup = True

    def _create_schema(self, schema):
        connection = self.connection
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        with ClientCursor(connection) as cursor:
            cursor.execute(sql.SQL("COMMENT ON SCHEMA {} IS %s").format(
                sql.Identifier(schema),
            ), (_MARKER,))
        identity = connection.execute(_SCHEMA, (schema,)).fetchone()
        if identity is None or identity[1:] != (self.owner, _MARKER):
            raise RuntimeError("새 시험 스키마를 확인할 수 없습니다")
        return identity[0]

    def _tables(self, oid):
        """일반 테이블의 OID와 registry 기본 키에 종속된 인덱스만 허용한다."""
        rows = self.connection.execute(
            """
            SELECT c.relname, c.oid, c.relkind,
                   pg_catalog.pg_get_userbyid(c.relowner) = %s,
                   parent.relname, i.indisprimary
            FROM pg_catalog.pg_class AS c
            LEFT JOIN pg_catalog.pg_index AS i ON i.indexrelid = c.oid
            LEFT JOIN pg_catalog.pg_class AS parent ON parent.oid = i.indrelid
            WHERE c.relnamespace = %s::oid
            """,
            (self.owner, oid),
        ).fetchall()
        tables = {}
        for name, relation_oid, kind, owned, parent, primary in rows:
            if not owned:
                raise RuntimeError("시험 관계의 소유자가 일치하지 않습니다")
            if kind == "r":
                tables[name] = relation_oid
            elif (kind, name, parent, primary) != ("i", f"{_REGISTRY}_pkey", _REGISTRY, True):
                raise RuntimeError("시험 관계 목록에 예상하지 못한 객체가 있습니다")
        return tables

    def prepare(self):
        """실제 승인 이름 14개와 출력에서 제외할 교체 키를 작게 준비한다."""
        connection = self.connection
        self.can_cleanup = False
        with connection.transaction(), connection.cursor() as cursor:
            oid = self._create_schema(self.candidate)
            for table, values in _replacement("first candidate").items():
                columns = list(_columns(table))
                if table == "dim_product":
                    columns.extend((("shape", 'varchar(12) COLLATE pg_catalog."C"'),
                                    ("amount", "numeric(12, 4)")))
                    values = [(*row, "검증값", Decimal("12.3400")) for row in values]
                    values.append(("0002", "복사할 행", None, None))
                relation = sql.Identifier(self.candidate, table)
                fields = sql.SQL(", ").join(
                    sql.SQL("{} {}").format(sql.Identifier(name), sql.SQL(kind))
                    for name, kind in columns
                )
                cursor.execute(sql.SQL("CREATE TABLE {} ({})").format(relation, fields))
                cursor.executemany(sql.SQL("INSERT INTO {} VALUES ({})").format(
                    relation, sql.SQL(", ").join(sql.Placeholder() for _ in columns),
                ), values)
            keys = sql.Identifier(self.candidate, "replace_keys")
            cursor.execute(sql.SQL("CREATE TABLE {} (table_name text, key text)").format(keys))
            cursor.execute(sql.SQL("INSERT INTO {} VALUES (%s, %s)").format(keys), ("dim_product", "0001"))
            tables = self._tables(oid)
            expected = {table for names in _TABLES.values() for table in names}
            if tables.keys() != expected | {"replace_keys"}:
                raise RuntimeError("준비 후보 관계 목록이 일치하지 않습니다")
        self.schemas[self.candidate] = oid
        self.relations[self.candidate] = tables
        self.can_cleanup = True

    def create_collision(self):
        """ops 생성 후 core에서 충돌하도록 시험 소유 대상을 미리 커밋한다."""
        connection = self.connection
        schema = self.targets["core"]
        self.can_cleanup = False
        with connection.transaction():
            oid = self._create_schema(schema)
            table = sql.Identifier(schema, "dim_date")
            connection.execute(sql.SQL("CREATE TABLE {} (sentinel text)").format(table))
            connection.execute(sql.SQL("INSERT INTO {} VALUES (%s)").format(table), ("keep",))
            tables = self._tables(oid)
            if tables.keys() != {"dim_date"}:
                raise RuntimeError("충돌 시험 관계 목록이 일치하지 않습니다")
        self.schemas[schema] = oid
        self.relations[schema] = tables
        self.can_cleanup = True

    def publish(self):
        self.can_cleanup = False
        result = publish_first_candidate(
            self.connection, candidate_schema=self.candidate, created_schemas=self.schemas,
            expected_owner=self.owner, run_id=_RUN_ID, target_aliases=self.targets,
        )
        if result["status"] == "published":
            self.schemas.update(result["target_schema_oids"])
            self.relations.update(result["target_relation_oids"])
        if result["status"] in {"published", "unpublished"} and not self.connection.closed:
            self.can_cleanup = self.connection.info.transaction_status == TransactionStatus.IDLE
        return result

    def identity_matches(self, schema, oid):
        return self.connection.execute(_SCHEMA, (schema,)).fetchone() == (oid, self.owner, _MARKER)

    def assert_owned(self, schema):
        oid = self.schemas[schema]
        if not self.identity_matches(schema, oid) or self._tables(oid) != self.relations[schema]:
            raise RuntimeError("시험 스키마 또는 관계의 생성 기록이 일치하지 않습니다")

    def assert_absent(self, schemas):
        for schema in schemas:
            if self.connection.execute(_SCHEMA, (schema,)).fetchone() is not None:
                raise RuntimeError("부재해야 하는 시험 스키마가 남아 있습니다")

    def _column_shape(self, oid):
        return self.connection.execute(
            """
            SELECT attname, atttypid, atttypmod, attcollation
            FROM pg_catalog.pg_attribute
            WHERE attrelid = %s::oid AND attnum > 0 AND NOT attisdropped
            ORDER BY attnum
            """,
            (oid,),
        ).fetchall()

    def snapshot(self, schema, tables):
        return {
            table: self.connection.execute(
                sql.SQL("SELECT pg_catalog.to_jsonb(r)::text FROM ONLY {} AS r ORDER BY 1")
                .format(sql.Identifier(schema, table)),
            ).fetchall()
            for table in tables
        }

    def assert_published(self, schema_oids, relation_oids, candidate_before):
        """현재 트랜잭션에서 14객체 전체와 registry 3행을 검증한다."""
        assert schema_oids.keys() == set(self.targets.values())
        assert relation_oids.keys() == schema_oids.keys()
        candidate_oids = self.relations[self.candidate]
        for role, tables in _TABLES.items():
            schema = self.targets[role]
            oid = schema_oids[schema]
            assert self.identity_matches(schema, oid)
            target_oids = self._tables(oid)
            assert target_oids == relation_oids[schema]
            expected_tables = {*tables, _REGISTRY} if role == "ops" else set(tables)
            assert target_oids.keys() == expected_tables
            for table in tables:
                assert self._column_shape(candidate_oids[table]) == self._column_shape(target_oids[table])
            assert self.snapshot(schema, tables) == {table: candidate_before[table] for table in tables}

        registry = sql.Identifier(self.targets["ops"], _REGISTRY)
        observed = self.connection.execute(
            sql.SQL("SELECT schema_name, created_by_run_id, created_at IS NOT NULL FROM {}").format(registry)
        ).fetchall()
        assert set(observed) == {(schema, _RUN_ID, True) for schema in self.targets.values()}
        assert len(observed) == 3
        self.assert_owned(self.candidate)
        assert self.snapshot(self.candidate, candidate_before) == candidate_before

    def cleanup(self):
        """이 시험이 만든 관계를 잠그고 OID·소유자·표식을 재확인한 뒤 정리한다."""
        connection = self.connection
        if not self.can_cleanup or connection.info.transaction_status != TransactionStatus.IDLE:
            raise RuntimeError("시험 객체를 안전하게 정리할 상태가 아닙니다")
        with connection.transaction():
            for schema in self.schemas:
                self.assert_owned(schema)
            for schema, tables in sorted(self.relations.items()):
                for table in sorted(tables):
                    connection.execute(sql.SQL("LOCK TABLE ONLY {} IN ACCESS EXCLUSIVE MODE").format(
                        sql.Identifier(schema, table),
                    ))
            for schema in self.schemas:
                self.assert_owned(schema)
            for schema, tables in self.relations.items():
                for table in tables:
                    connection.execute(sql.SQL("DROP TABLE {} RESTRICT").format(
                        sql.Identifier(schema, table),
                    ))
                connection.execute(sql.SQL("DROP SCHEMA {} RESTRICT").format(sql.Identifier(schema)))
        with connection.transaction():
            connection.execute("SET TRANSACTION READ ONLY")
            self.assert_absent(self.schemas)
