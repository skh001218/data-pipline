"""Publish category marts under the filming registry contract."""

import json
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from hashlib import sha256
from uuid import uuid4

from psycopg import Connection, sql
from psycopg.errors import DuplicateTable, UniqueViolation

from .local_publication import MartTarget
from .stage2_dynamic_gold import Stage2DynamicGoldStore, _schema, _transaction
from .stage2_gold_store import (
    BeforeCommit,
    CategoryRow,
    Connect,
    PublicationConflict,
    PublicationVersion,
    _MAX_CATEGORY_ROWS,
    _category_rows,
    _exact_text,
    _recheck,
)
from .stage2_publication_binding import PublicationEnrollment

_REGISTRY_NAME = "mart_registry"


def _canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _digest(value: object) -> str:
    return sha256(_canonical(value).encode()).hexdigest()


def provision_stage2_filming_registry(enrollment: PublicationEnrollment, *, connect: Connect) -> None:
    """Install the public registry in the already enrolled Gold schema."""
    registry = sql.Identifier(_schema(enrollment), _REGISTRY_NAME)
    with _transaction(connect, read_only=False) as conn:
        conn.execute(sql.SQL("""
            CREATE TABLE {} (
                mart_name text COLLATE pg_catalog."C" PRIMARY KEY,
                table_name text NOT NULL,
                time_column text NOT NULL,
                category_column text,
                metric_column text NOT NULL,
                metric_unit text NOT NULL,
                source_ref text NOT NULL,
                current_version integer NOT NULL CHECK (current_version > 0),
                published_at timestamptz NOT NULL
            )
        """).format(registry))


@dataclass(frozen=True)
class _CurrentReceipt:
    receipt: PublicationVersion
    idempotency_key_sha256: str
    data_as_of: datetime | None
    category_policy_sha256: str | None

    @property
    def version(self) -> int:
        return self.receipt.version


class Stage2FilmingGoldStore(Stage2DynamicGoldStore):
    """Keep one registry pointer and one application-owned receipt per mart."""

    def __init__(
        self,
        enrollment: PublicationEnrollment,
        *,
        target: MartTarget,
        metric_id: str,
        connect_read: Connect,
        connect_write: Connect,
        category_column: str,
        metric_unit: str = "원",
    ) -> None:
        if type(category_column) is not str or not _exact_text(metric_unit):
            raise ValueError("Expected a category column and metric unit.")
        super().__init__(
            enrollment, target=target, metric_id=metric_id, connect_read=connect_read,
            connect_write=connect_write, category_column=category_column,
        )
        if target.name == _REGISTRY_NAME:
            raise ValueError("The filming registry name is reserved.")

        self._registry = sql.Identifier(enrollment.gold_target, _REGISTRY_NAME)
        self._public_fields = (target.name, "day", "category", "total", metric_unit, enrollment.source.relation)
        self._binding_digest = _digest((enrollment.gold_target, metric_id, category_column, self._public_fields))
        self._source_digest = _digest((target.source_id, self._source_stamp))

    def _read_daily(
        self, version: PublicationVersion, start: date, end: date, policy: str | None,
    ) -> list[tuple]:
        if type(start) is not date or type(end) is not date or start > end:
            raise ValueError("Expected an ordered range of calendar dates.")
        with _transaction(self._connect_read, read_only=True) as conn:
            entry = self._require_current(conn, version, policy)
            return conn.execute(sql.SQL("""
                SELECT day, category, total FROM ONLY {}
                WHERE version = %s::integer AND day BETWEEN %s::date AND %s::date
                ORDER BY day, category LIMIT %s::integer
            """).format(self._table), (entry.version, start, end, _MAX_CATEGORY_ROWS + 1)).fetchall()

    def _current(self, conn: Connection, *, for_update: bool = False) -> _CurrentReceipt | None:
        row = conn.execute(sql.SQL("""
            SELECT r.table_name, r.time_column, r.category_column, r.metric_column, r.metric_unit,
                   r.source_ref, r.current_version, c.oid, c.relkind, d.description
            FROM ONLY {registry} AS r
            LEFT JOIN pg_catalog.pg_class AS c ON c.oid = pg_catalog.to_regclass(%s::text)
            LEFT JOIN pg_catalog.pg_description AS d
                ON d.classoid = 'pg_catalog.pg_class'::pg_catalog.regclass
                AND d.objoid = c.oid AND d.objsubid = 0
            WHERE r.mart_name = %s::text
            {lock}
        """).format(
            registry=self._registry, lock=sql.SQL("FOR UPDATE OF r" if for_update else ""),
        ), (self._table.as_string(), self._target.name)).fetchone()
        if row is None:
            return None

        *public_fields, version, oid, kind, comment = row
        if tuple(public_fields) != self._public_fields or kind != "r" or comment is None:
            raise PublicationConflict("Filming registry binding or storage differs from the enrolled mart.")
        try:
            value = json.loads(comment)
            receipt = PublicationVersion(value["version"], value["ref"], value["checksum"])
            watermark = value["data_as_of"]
            data_as_of = datetime.fromisoformat(watermark) if watermark is not None else None
            policy = value["category_policy_sha256"]
            self._validate_metadata(data_as_of, policy)
            key = value["idempotency_key_sha256"]
            if (
                receipt.version != version
                or type(key) is not str
                or len(key) != 64
                or any(char not in "0123456789abcdef" for char in key)
                or comment != self._comment(oid, receipt, key, data_as_of, policy)
            ):
                raise ValueError("Invalid filming receipt.")
        except (KeyError, TypeError, ValueError, OverflowError, RecursionError) as exc:
            raise PublicationConflict("Filming receipt is malformed or mismatched.") from exc
        return _CurrentReceipt(receipt, key, data_as_of, policy)

    def _comment(
        self,
        oid: int,
        receipt: PublicationVersion,
        key: str,
        data_as_of: datetime | None,
        policy: str | None,
    ) -> str:
        return _canonical({
            "binding_sha256": self._binding_digest,
            "table_oid": oid,
            "source_snapshot_sha256": self._source_digest,
            "version": receipt.version,
            "ref": receipt.ref,
            "checksum": receipt.checksum,
            "idempotency_key_sha256": key,
            "data_as_of": data_as_of.astimezone(UTC).isoformat() if data_as_of is not None else None,
            "category_policy_sha256": policy,
        })

    def _create_filming_table(self, conn: Connection) -> None:
        table_ref = self._table.as_string()
        if conn.execute("SELECT pg_catalog.to_regclass(%s::text)", (table_ref,)).fetchone()[0] is not None:
            raise PublicationConflict("An unregistered relation already occupies the filming mart name.")

        try:
            conn.execute(sql.SQL("""
                CREATE TABLE IF NOT EXISTS {} (
                    version integer CHECK (version > 0),
                    day date CHECK (pg_catalog.isfinite(day)),
                    category text COLLATE pg_catalog."C",
                    total numeric NOT NULL CHECK (total > '-Infinity'::numeric AND total < 'Infinity'::numeric),
                    PRIMARY KEY (version, day, category)
                )
            """).format(self._table))
        except (DuplicateTable, UniqueViolation) as exc:
            raise PublicationConflict("An unregistered relation already occupies the filming mart name.") from exc

        # IF NOT EXISTS can skip creation if another DDL writer claims the name.
        created = conn.execute("""
            SELECT 1 FROM pg_catalog.pg_class
            WHERE oid = pg_catalog.to_regclass(%s::text) AND xmin = pg_catalog.pg_current_xact_id()::xid
        """, (table_ref,)).fetchone()
        if created is None:
            raise PublicationConflict("An unregistered relation already occupies the filming mart name.")

    def publish_and_register(
        self,
        target: MartTarget,
        rows: Iterable[CategoryRow],
        *,
        before_commit: BeforeCommit,
        idempotency_key: str,
        data_as_of: datetime | None = None,
        category_policy_sha256: str | None = None,
    ) -> PublicationVersion:
        """Publish under the mart lock or return the matching current receipt."""
        self._check_target(target)
        if not _exact_text(idempotency_key):
            raise ValueError("Expected a server idempotency key.")
        self._validate_metadata(data_as_of, category_policy_sha256)
        if data_as_of is not None:
            data_as_of = data_as_of.astimezone(UTC)
        daily = _category_rows(rows)
        key = _digest(idempotency_key)
        checksum = _digest((
            "categories", self._category_column, category_policy_sha256,
            data_as_of.isoformat() if data_as_of is not None else None,
            [(day.isoformat(), category, str(total)) for day, category, total in daily],
        ))
        columns = sql.SQL("version, day, category, total")

        with _transaction(self._connect_write, read_only=False) as conn:
            conn.execute("SELECT pg_catalog.pg_advisory_xact_lock(%s::bigint)", (self._lock_key,))
            head = self._current(conn, for_update=True)
            _recheck(before_commit)
            if head is not None:
                self._check_registered_table(conn, columns)
                if self._current(conn) != head:
                    raise PublicationConflict("Filming receipt changed while locking the mart.")
            if head is not None and head.idempotency_key_sha256 == key:
                if head.receipt.checksum != checksum:
                    raise PublicationConflict("Idempotency key was used for different publication inputs.")
                release = head.receipt
            else:
                version = 1 if head is None else head.version + 1
                if version >= 2**31:
                    raise PublicationConflict("Filming mart version exceeds the integer limit.")
                release = PublicationVersion(version, uuid4().hex, checksum)
                if head is None:
                    self._create_filming_table(conn)
                with conn.cursor() as cursor:
                    cursor.executemany(sql.SQL("""
                        INSERT INTO {} ({}) VALUES (%s::integer, %s::date, %s::text, %s::numeric)
                    """).format(self._table, columns), ((version, *row) for row in daily))
                oid = conn.execute("SELECT pg_catalog.to_regclass(%s::text)::oid", (self._table.as_string(),)).fetchone()[0]
                conn.execute(sql.SQL("COMMENT ON TABLE {} IS {}").format(self._table, sql.Literal(
                    self._comment(oid, release, key, data_as_of, category_policy_sha256),
                )))
                conn.execute(sql.SQL("""
                    INSERT INTO {} (mart_name, table_name, time_column, category_column, metric_column,
                                    metric_unit, source_ref, current_version, published_at)
                    VALUES (%s::text, %s::text, %s::text, %s::text, %s::text,
                            %s::text, %s::text, %s::integer, pg_catalog.clock_timestamp())
                    ON CONFLICT (mart_name) DO UPDATE
                    SET current_version = EXCLUDED.current_version, published_at = EXCLUDED.published_at
                """).format(self._registry), (target.name, *self._public_fields, version))
            _recheck(before_commit)
        return release


def create_stage2_filming_gold_store(
    enrollment: PublicationEnrollment,
    *,
    target: MartTarget,
    metric_id: str,
    connect_read: Connect,
    connect_write: Connect,
    category_column: str,
    metric_unit: str = "원",
) -> Stage2FilmingGoldStore:
    """Bind the filming store to an installer-approved category mart."""
    return Stage2FilmingGoldStore(
        enrollment, target=target, metric_id=metric_id, connect_read=connect_read,
        connect_write=connect_write, category_column=category_column, metric_unit=metric_unit,
    )
