"""Catalog-only inspection of an admitted PostgreSQL connection."""

from dataclasses import dataclass
from enum import Enum

import psycopg
from psycopg.rows import tuple_row


class ProbeFailure(str, Enum):
    INVALID_TARGET = "invalid_target"
    CONNECTION_NOT_IDLE = "connection_not_idle"
    WRITER_ROLE = "writer_role"
    TABLE_UNAVAILABLE = "table_unavailable"
    SELECT_REQUIRED = "select_required"
    CATALOG_QUERY_FAILED = "catalog_query_failed"


class SourceProbeError(RuntimeError):
    def __init__(self, reason: ProbeFailure) -> None:
        self.reason = reason
        super().__init__(reason.value)


@dataclass(frozen=True)
class Column:
    name: str
    data_type: str
    nullable: bool


@dataclass(frozen=True)
class ForeignKey:
    name: str
    columns: tuple[str, ...]
    referenced_schema: str
    referenced_table: str
    referenced_columns: tuple[str, ...]


@dataclass(frozen=True)
class ReplicationCapabilities:
    wal_level: str
    role_has_replication: bool
    publications: tuple[str, ...]

    @property
    def prerequisites_met(self) -> bool:
        return self.wal_level == "logical" and self.role_has_replication and bool(
            self.publications
        )


@dataclass(frozen=True)
class PostgresSource:
    schema: str
    table: str
    columns: tuple[Column, ...]
    primary_key: tuple[str, ...]
    unique_keys: tuple[tuple[str, ...], ...]
    time_columns: tuple[str, ...]
    foreign_keys: tuple[ForeignKey, ...]
    replication: ReplicationCapabilities


_ROLE = """
    SELECT r.rolsuper OR EXISTS (
        SELECT 1
        FROM pg_class AS c
        JOIN pg_namespace AS n ON n.oid = c.relnamespace
        WHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
          AND CASE
              WHEN c.relkind IN ('r', 'p', 'v', 'm', 'f') THEN
                  pg_has_role(c.relowner, 'USAGE')
                  OR has_table_privilege(c.oid, 'INSERT, UPDATE, DELETE, TRUNCATE')
                  OR has_any_column_privilege(c.oid, 'INSERT, UPDATE')
              WHEN c.relkind = 'S' THEN
                  pg_has_role(c.relowner, 'USAGE')
                  OR has_sequence_privilege(c.oid, 'USAGE, UPDATE')
              ELSE false
          END
    ), r.rolreplication, current_setting('wal_level')
    FROM pg_roles AS r
    WHERE r.rolname = current_user
"""

_TABLE = """
    SELECT c.oid, has_schema_privilege(n.oid, 'USAGE')
                  AND has_table_privilege(c.oid, 'SELECT')
    FROM pg_class AS c
    JOIN pg_namespace AS n ON n.oid = c.relnamespace
    WHERE n.nspname::text = %s AND c.relname::text = %s
      AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
      AND c.relkind IN ('r', 'p')
"""

_COLUMNS = """
    WITH RECURSIVE column_types AS (
        SELECT a.attnum, a.attname, a.atttypid, a.atttypmod, a.attnotnull,
               t.typbasetype, t.typnotnull, t.oid AS base_oid
        FROM pg_attribute AS a
        JOIN pg_type AS t ON t.oid = a.atttypid
        WHERE a.attrelid = %s AND a.attnum > 0 AND NOT a.attisdropped
        UNION ALL
        SELECT c.attnum, c.attname, c.atttypid, c.atttypmod, c.attnotnull,
               t.typbasetype, c.typnotnull OR t.typnotnull, t.oid
        FROM column_types AS c
        JOIN pg_type AS t ON t.oid = c.typbasetype
    )
    SELECT attname, format_type(atttypid, atttypmod), NOT (attnotnull OR typnotnull),
           base_oid IN ('date'::regtype, 'time'::regtype, 'timetz'::regtype,
                        'timestamp'::regtype, 'timestamptz'::regtype)
    FROM column_types
    WHERE typbasetype = 0
    ORDER BY attnum
"""

_KEYS = """
    SELECT con.contype::text, con.conname::text,
           ARRAY(
               SELECT a.attname::text
               FROM unnest(con.conkey) WITH ORDINALITY AS k(attnum, position)
               JOIN pg_attribute AS a ON a.attrelid = con.conrelid AND a.attnum = k.attnum
               ORDER BY k.position
           ),
           n.nspname::text, c.relname::text,
           ARRAY(
               SELECT a.attname::text
               FROM unnest(con.confkey) WITH ORDINALITY AS k(attnum, position)
               JOIN pg_attribute AS a ON a.attrelid = con.confrelid AND a.attnum = k.attnum
               ORDER BY k.position
           )
    FROM pg_constraint AS con
    LEFT JOIN pg_class AS c ON c.oid = con.confrelid
    LEFT JOIN pg_namespace AS n ON n.oid = c.relnamespace
    WHERE con.conrelid = %s AND con.contype IN ('p', 'u', 'f')
    ORDER BY con.conname, con.oid
"""

_PUBLICATIONS = """
    SELECT pubname::text
    FROM pg_publication_tables
    WHERE schemaname::text = %s AND tablename::text = %s
      AND (%s::text IS NULL OR pubname::text = %s)
    ORDER BY pubname
"""


def probe_postgres(
    connection: psycopg.Connection,
    schema: str,
    table: str,
    *,
    publication: str | None = None,
) -> PostgresSource:
    """Probe an idle connection reserved by the caller for this invocation.

    The effective role must have schema USAGE, table-level SELECT, and no
    effective data-write privileges on user relations in the database. With a
    publication name, only membership in that publication counts. The
    replication result reports the catalog prerequisites checked here.
    """
    identifiers = (schema, table) if publication is None else (schema, table, publication)
    if any(not isinstance(name, str) or not name or "\x00" in name for name in identifiers):
        raise SourceProbeError(ProbeFailure.INVALID_TARGET)
    if connection.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
        raise SourceProbeError(ProbeFailure.CONNECTION_NOT_IDLE)

    try:
        with connection.transaction(), connection.cursor(row_factory=tuple_row) as cursor:
            cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            cursor.execute("SET LOCAL search_path = pg_catalog, pg_temp")
            writer, role_has_replication, wal_level = cursor.execute(_ROLE).fetchone()
            if writer:
                raise SourceProbeError(ProbeFailure.WRITER_ROLE)

            relation = cursor.execute(_TABLE, (schema, table)).fetchone()
            if relation is None:
                raise SourceProbeError(ProbeFailure.TABLE_UNAVAILABLE)
            relation_oid, can_select = relation
            if not can_select:
                raise SourceProbeError(ProbeFailure.SELECT_REQUIRED)

            columns = []
            time_columns = []
            for name, data_type, nullable, temporal in cursor.execute(
                _COLUMNS, (relation_oid,)
            ):
                columns.append(Column(name, data_type, nullable))
                if temporal:
                    time_columns.append(name)

            primary_key = ()
            unique_keys = []
            foreign_keys = []
            for kind, name, local, ref_schema, ref_table, remote in cursor.execute(
                _KEYS, (relation_oid,)
            ):
                if kind == "p":
                    primary_key = tuple(local)
                elif kind == "u":
                    unique_keys.append(tuple(local))
                else:
                    foreign_keys.append(
                        ForeignKey(name, tuple(local), ref_schema, ref_table, tuple(remote))
                    )

            publications = tuple(
                name
                for (name,) in cursor.execute(
                    _PUBLICATIONS, (schema, table, publication, publication)
                )
            )
    except psycopg.Error:
        raise SourceProbeError(ProbeFailure.CATALOG_QUERY_FAILED) from None

    return PostgresSource(
        schema,
        table,
        tuple(columns),
        primary_key,
        tuple(unique_keys),
        tuple(time_columns),
        tuple(foreign_keys),
        ReplicationCapabilities(wal_level, role_has_replication, publications),
    )
