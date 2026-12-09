"""Publish approved, versioned marts in an operator-enrolled gold schema."""

import json
import re
from collections.abc import Iterable
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from hashlib import sha256
from uuid import uuid4

from psycopg import Connection, IsolationLevel, sql
from psycopg.errors import DuplicateTable, UndefinedColumn, UndefinedTable
from psycopg.pq import TransactionStatus
from psycopg.rows import tuple_row
from psycopg.types.json import Jsonb

from .local_publication import MartTarget
from .stage2_gold_store import (
    BeforeCommit,
    CategoryRow,
    Connect,
    CountRow,
    PublicationConflict,
    PublicationVersion,
    TotalRow,
    _MAX_CATEGORY_LENGTH,
    _MAX_CATEGORY_ROWS,
    _METRIC_ID,
    _SHA256,
    _category_rows,
    _count_rows,
    _daily_rows,
    _exact_text,
    _recheck,
)
from .stage2_publication_binding import PublicationEnrollment

_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}")
_SYSTEM_COLUMNS = frozenset({"tableoid", "xmin", "cmin", "xmax", "cmax", "ctid", "oid"})


def _identifier(value: str, *, reserved: tuple[str, ...] = ()) -> str:
    if type(value) is not str or not _IDENTIFIER.fullmatch(value):
        raise ValueError("Expected an ASCII SQL identifier of at most 63 bytes.")
    folded = value.lower()
    if folded.startswith(("stage2_", "pg_")) or folded in _SYSTEM_COLUMNS or folded in reserved:
        raise ValueError("Reserved identifier in the Stage 2 mart contract.")
    return value


def _schema(enrollment: PublicationEnrollment) -> str:
    if type(enrollment) is not PublicationEnrollment:
        raise ValueError("Expected a trusted Stage 2 enrollment.")
    return enrollment.gold_target


def _registry(schema: str) -> sql.Identifier:
    return sql.Identifier(schema, "stage2_mart_registry")


@contextmanager
def _transaction(connect: Connect, *, read_only: bool):
    with connect() as conn:
        if conn.info.transaction_status != TransactionStatus.IDLE:
            raise ValueError("Connection callback must return a fresh idle connection.")
        conn.row_factory = tuple_row
        conn.isolation_level = IsolationLevel.REPEATABLE_READ if read_only else IsolationLevel.READ_COMMITTED
        conn.read_only = read_only
        with conn.transaction():
            conn.execute("SET LOCAL search_path TO pg_catalog")
            try:
                yield conn
            except (UndefinedColumn, UndefinedTable) as exc:
                raise PublicationConflict("Stage 2 registry or mart storage is unavailable.") from exc


def provision_stage2_mart_registry(enrollment: PublicationEnrollment, *, connect: Connect) -> None:
    """Install the registry in an existing dedicated source schema."""
    registry = _registry(_schema(enrollment))
    with _transaction(connect, read_only=False) as conn:
        conn.execute(sql.SQL("""
            CREATE TABLE {} (
                mart_name text COLLATE pg_catalog."C" NOT NULL,
                table_name text COLLATE pg_catalog."C" NOT NULL CHECK (table_name = mart_name),
                source_id text COLLATE pg_catalog."C" NOT NULL,
                metric_id text COLLATE pg_catalog."C" NOT NULL,
                version bigint NOT NULL CHECK (version > 0),
                ref text NOT NULL,
                checksum text NOT NULL,
                idempotency_key text COLLATE pg_catalog."C" NOT NULL,
                source_stamp text NOT NULL,
                column_roles jsonb NOT NULL,
                data_as_of timestamptz CHECK (pg_catalog.isfinite(data_as_of)),
                category_policy_sha256 text COLLATE pg_catalog."C"
                    CHECK (category_policy_sha256 ~ '^[0-9a-f]{{64}}$'),
                published_at timestamptz NOT NULL DEFAULT pg_catalog.clock_timestamp(),
                PRIMARY KEY (mart_name, version),
                UNIQUE (mart_name, idempotency_key)
            )
        """).format(registry))


def create_stage2_dynamic_gold_store(
    enrollment: PublicationEnrollment,
    *,
    target: MartTarget,
    metric_id: str,
    connect_read: Connect,
    connect_write: Connect,
    category_column: str | None = None,
    measure_names: tuple[str, ...] = (),
) -> "Stage2DynamicGoldStore":
    """Bind the runtime to an exact mart and its approved columns.

    The operator supplies the registry, schema privileges, and reader default
    privileges for objects created by the writer in this dedicated schema.
    """
    return Stage2DynamicGoldStore(
        enrollment, target=target, metric_id=metric_id, connect_read=connect_read, connect_write=connect_write,
        category_column=category_column, measure_names=measure_names,
    )


@dataclass(frozen=True)
class _RegistryEntry:
    version: int
    ref: str
    checksum: str
    table_name: str
    source_id: str
    metric_id: str
    source_stamp: str
    column_roles: dict
    data_as_of: datetime | None
    category_policy_sha256: str | None

    @property
    def receipt(self) -> PublicationVersion:
        return PublicationVersion(self.version, self.ref, self.checksum)


class Stage2DynamicGoldStore:
    """Create the physical mart on approval and append each release atomically."""

    def __init__(
        self,
        enrollment: PublicationEnrollment,
        *,
        target: MartTarget,
        metric_id: str,
        connect_read: Connect,
        connect_write: Connect,
        category_column: str | None = None,
        measure_names: tuple[str, ...] = (),
    ) -> None:
        schema = _schema(enrollment)
        source = enrollment.source
        if (
            type(target) is not MartTarget or type(target.source_id) is not str
            or target.source_id != source.source_id
        ):
            raise ValueError("Expected a mart target for the enrolled source.")
        _identifier(target.name)
        if type(metric_id) is not str or not _METRIC_ID.fullmatch(metric_id):
            raise ValueError("Expected an exact Stage 2 metric ID.")
        if type(measure_names) is not tuple:
            raise ValueError("Expected a tuple of approved count names.")
        for name in measure_names:
            _identifier(name, reserved=("day", "version"))
        if len(set(measure_names)) != len(measure_names):
            raise ValueError("Expected distinct count names.")
        if category_column is not None:
            _identifier(category_column, reserved=("day", "version", "total"))
            if measure_names:
                raise ValueError("Category marts require a total measure.")

        self._target = target
        self._metric_id = metric_id
        self._connect_read = connect_read
        self._connect_write = connect_write
        self._category_column = category_column
        self._measure_names = measure_names
        self._columns = ("day",) + ((category_column,) if category_column is not None else ()) + (
            measure_names or ("total",)
        )
        self._column_roles = {"time": "day", "category": category_column, "measures": list(measure_names or ("total",))}
        self._source_stamp = json.dumps((source.version, source.relation, source.silver_identity))
        self._registry = _registry(schema)
        self._table = sql.Identifier(schema, target.name)
        lock_digest = sha256(json.dumps((schema, target.name), separators=(",", ":")).encode()).digest()
        self._lock_key = int.from_bytes(lock_digest[:8], "big", signed=True)

    def _check_target(self, target: MartTarget) -> None:
        if (
            type(target) is not MartTarget or type(target.source_id) is not str
            or type(target.name) is not str or target != self._target
        ):
            raise PublicationConflict("Mart target differs from the enrolled target.")

    def assert_approved_shape(
        self, target: MartTarget, *, category_column: str | None, measure_names: tuple[str, ...],
    ) -> None:
        """Check an approved plan against this store before reading Silver."""
        self._check_target(target)
        if (
            (category_column is not None and type(category_column) is not str)
            or category_column != self._category_column
            or type(measure_names) is not tuple
            or any(type(name) is not str for name in measure_names)
            or measure_names != self._measure_names
        ):
            raise PublicationConflict("Approved plan columns differ from the enrolled mart.")

    def _entry(self, conn: Connection, *, idempotency_key: str | None = None) -> _RegistryEntry | None:
        if idempotency_key is None:
            selection = sql.SQL("ORDER BY version DESC LIMIT 1")
            params = (self._target.name,)
        else:
            selection = sql.SQL('AND idempotency_key COLLATE pg_catalog."C" = %s')
            params = (self._target.name, idempotency_key)
        row = conn.execute(sql.SQL("""
            SELECT version, ref, checksum, table_name, source_id, metric_id, source_stamp,
                   column_roles, data_as_of, category_policy_sha256
            FROM ONLY {registry} WHERE mart_name COLLATE pg_catalog."C" = %s
            {selection}
        """).format(registry=self._registry, selection=selection), params).fetchone()
        if row is None:
            return None
        entry = _RegistryEntry(*row)
        if (
            entry.table_name != self._target.name or entry.source_id != self._target.source_id
            or entry.metric_id != self._metric_id or entry.column_roles != self._column_roles
        ):
            raise PublicationConflict("Stage 2 registry binding differs from the enrolled mart.")
        self._validate_metadata(entry.data_as_of, entry.category_policy_sha256)
        return entry

    def _validate_metadata(self, data_as_of: datetime | None, policy: str | None) -> None:
        if policy is not None and (
            self._category_column is None or type(policy) is not str or not _SHA256.fullmatch(policy)
        ):
            raise ValueError("Expected a lowercase SHA-256 policy digest for a category mart.")
        if data_as_of is not None and (
            self._category_column is None or not isinstance(data_as_of, datetime) or data_as_of.utcoffset() is None
        ):
            raise ValueError("Expected a timezone-aware source watermark for a category mart.")

    def _create_table(self, conn: Connection) -> None:
        definitions = [
            sql.SQL('"version" bigint NOT NULL CHECK ("version" > 0)'),
            sql.SQL('"day" date NOT NULL CHECK (pg_catalog.isfinite("day"))'),
        ]
        key = ["version", "day"]
        if self._category_column is not None:
            category = sql.Identifier(self._category_column)
            definitions.append(sql.SQL("""
                {category} text COLLATE pg_catalog."C" NOT NULL CHECK (
                    char_length({category}) BETWEEN 1 AND {max_length}
                    AND {category} = btrim({category}) AND {category} !~ '[[:cntrl:]]'
                )
            """).format(category=category, max_length=sql.Literal(_MAX_CATEGORY_LENGTH)))
            key.append(self._category_column)
        if self._measure_names:
            definitions.extend(sql.SQL("""
                {count} numeric NOT NULL CHECK (
                    {count} >= 0 AND {count} < 'Infinity'::numeric AND {count} = trunc({count})
                )
            """).format(count=sql.Identifier(name)) for name in self._measure_names)
        else:
            definitions.append(sql.SQL("""
                "total" numeric NOT NULL CHECK ("total" > '-Infinity'::numeric AND "total" < 'Infinity'::numeric)
            """))
        definitions.append(sql.SQL("PRIMARY KEY ({})").format(sql.SQL(", ").join(map(sql.Identifier, key))))
        try:
            conn.execute(sql.SQL("CREATE TABLE {} ({})").format(self._table, sql.SQL(", ").join(definitions)))
        except DuplicateTable as exc:
            raise PublicationConflict("An unregistered relation already occupies the mart name.") from exc

    def _check_registered_table(self, conn: Connection, columns: sql.Composable) -> None:
        # Hold the relation stable, including against changes to inheritance.
        conn.execute(sql.SQL("LOCK TABLE ONLY {} IN SHARE UPDATE EXCLUSIVE MODE").format(self._table))
        valid = conn.execute("""
            SELECT 1 FROM pg_catalog.pg_class AS c
            WHERE c.oid = pg_catalog.to_regclass(%s)
              AND c.relkind = 'r'
              AND pg_catalog.pg_get_userbyid(c.relowner) = CURRENT_USER
              AND NOT EXISTS (
                  SELECT 1 FROM pg_catalog.pg_inherits AS i
                  WHERE i.inhrelid = c.oid OR i.inhparent = c.oid
              )
        """, (self._table.as_string(),)).fetchone()
        if valid is None:
            raise PublicationConflict("Registered storage must be an ordinary standalone table owned by the writer.")
        conn.execute(sql.SQL("SELECT {} FROM ONLY {} LIMIT 0").format(columns, self._table))

    def publish_and_register(
        self,
        target: MartTarget,
        rows: Iterable[TotalRow | CountRow | CategoryRow],
        *,
        before_commit: BeforeCommit,
        idempotency_key: str,
        data_as_of: datetime | None = None,
        category_policy_sha256: str | None = None,
    ) -> PublicationVersion:
        """Publish one version or return the original receipt for an identical retry."""
        self._check_target(target)
        if not _exact_text(idempotency_key):
            raise ValueError("Expected a server idempotency key.")
        self._validate_metadata(data_as_of, category_policy_sha256)
        if data_as_of is not None:
            data_as_of = data_as_of.astimezone(UTC)
        if self._category_column is not None:
            daily = _category_rows(rows)
            payload = (
                "categories", self._category_column, category_policy_sha256,
                data_as_of.isoformat() if data_as_of is not None else None,
                [(day.isoformat(), category, str(total)) for day, category, total in daily],
            )
        elif self._measure_names:
            counts = _count_rows(rows, self._measure_names)
            daily = [(day, *values) for day, values in counts]
            payload = ("counts", self._measure_names, [
                (day.isoformat(), list(map(str, values))) for day, values in counts
            ])
        else:
            daily = _daily_rows(rows)
            payload = [(day.isoformat(), str(total)) for day, total in daily]
        checksum = sha256(json.dumps(payload, separators=(",", ":")).encode()).hexdigest()

        with _transaction(self._connect_write, read_only=False) as conn:
            conn.execute("SELECT pg_catalog.pg_advisory_xact_lock(%s::bigint)", (self._lock_key,))
            # READ COMMITTED gives the registry lookup a fresh snapshot after the lock.
            head = self._entry(conn)
            prior = self._entry(conn, idempotency_key=idempotency_key) if head is not None else None
            _recheck(before_commit)
            columns = sql.SQL(", ").join(map(sql.Identifier, ("version", *self._columns)))
            if head is not None:
                # Verify the existing table even when the approved payload is empty.
                self._check_registered_table(conn, columns)
            if prior is not None:
                if (
                    prior.checksum != checksum or prior.source_stamp != self._source_stamp
                    or prior.category_policy_sha256 != category_policy_sha256 or prior.data_as_of != data_as_of
                ):
                    raise PublicationConflict("Idempotency key was used for different publication inputs.")
                release = prior.receipt
            else:
                release = PublicationVersion(1 if head is None else head.receipt.version + 1, uuid4().hex, checksum)
                if head is None:
                    self._create_table(conn)
                with conn.cursor() as cursor:
                    cursor.executemany(sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
                        self._table, columns, sql.SQL(", ").join(sql.Placeholder() * (len(self._columns) + 1)),
                    ), ((release.version, *row) for row in daily))
                conn.execute(sql.SQL("""
                    INSERT INTO {} (
                        mart_name, table_name, source_id, metric_id, version, ref, checksum,
                        idempotency_key, source_stamp, column_roles, data_as_of, category_policy_sha256, published_at
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, pg_catalog.clock_timestamp())
                """).format(self._registry), (
                    target.name, target.name, target.source_id, self._metric_id, release.version, release.ref,
                    release.checksum, idempotency_key, self._source_stamp, Jsonb(self._column_roles),
                    data_as_of, category_policy_sha256,
                ))
            _recheck(before_commit)
        return release

    def _current(self, conn: Connection) -> _RegistryEntry | None:
        entry = self._entry(conn)
        return entry if entry is not None and entry.source_stamp == self._source_stamp else None

    def read_committed(self, target: MartTarget) -> PublicationVersion | None:
        """Return the committed head for the enrolled source revision."""
        self._check_target(target)
        with _transaction(self._connect_read, read_only=True) as conn:
            entry = self._current(conn)
            return entry.receipt if entry is not None else None

    def read_registered(self, metric_id: str) -> PublicationVersion | None:
        """Resolve the enrolled metric to its current registered release."""
        if type(metric_id) is not str or metric_id != self._metric_id:
            return None
        return self.read_committed(self._target)

    def _require_current(
        self, conn: Connection, version: PublicationVersion, policy: str | None,
    ) -> _RegistryEntry:
        if type(version) is not PublicationVersion:
            raise ValueError("Expected an exact Stage 2 receipt.")
        self._validate_metadata(None, policy)
        entry = self._current(conn)
        if entry is None or entry.receipt != version or entry.category_policy_sha256 != policy:
            raise PublicationConflict("Requested release is unavailable or no longer registered.")
        return entry

    def _read_daily(
        self, version: PublicationVersion, start: date, end: date, policy: str | None,
    ) -> list[tuple]:
        if type(start) is not date or type(end) is not date or start > end:
            raise ValueError("Expected an ordered range of calendar dates.")
        order = sql.SQL('ORDER BY "day"')
        if self._category_column is not None:
            order += sql.SQL(", {} LIMIT {}").format(
                sql.Identifier(self._category_column), sql.Literal(_MAX_CATEGORY_ROWS + 1),
            )
        with _transaction(self._connect_read, read_only=True) as conn:
            # Both statements share the snapshot established by the registry lookup.
            entry = self._require_current(conn, version, policy)
            return conn.execute(sql.SQL("""
                SELECT {columns} FROM ONLY {table}
                WHERE "version" = %s AND "day" BETWEEN %s AND %s
                {order}
            """).format(
                columns=sql.SQL(", ").join(map(sql.Identifier, self._columns)),
                table=self._table, order=order,
            ), (entry.version, start, end)).fetchall()

    def read_rows(
        self, version: PublicationVersion, start: date, end: date,
    ) -> list[dict[str, date | Decimal | int]]:
        """Read inclusive daily totals or named counts for the exact current receipt."""
        if self._category_column is not None:
            raise PublicationConflict("Category marts require read_category_rows.")
        rows = self._read_daily(version, start, end, None)
        if self._measure_names:
            return [
                {"day": day, **dict(zip(self._measure_names, map(int, counts), strict=True))}
                for day, *counts in rows
            ]
        return [{"day": day, "total": total} for day, total in rows]

    def read_category_rows(
        self, version: PublicationVersion, start: date, end: date, *, category_policy_sha256: str | None = None,
    ) -> list[dict[str, date | str | Decimal]]:
        """Read inclusive category rows using the service's category result key."""
        if self._category_column is None:
            raise PublicationConflict("Category rows require a category mart.")
        rows = self._read_daily(version, start, end, category_policy_sha256)
        if len(rows) > _MAX_CATEGORY_ROWS:
            raise PublicationConflict("Requested release exceeds the category row limit.")
        return [{"day": day, "category": category, "total": total} for day, category, total in rows]

    def read_data_as_of(
        self, version: PublicationVersion, *, category_policy_sha256: str | None = None,
    ) -> datetime:
        """Read the source watermark for the exact current category receipt."""
        if self._category_column is None:
            raise PublicationConflict("Source watermarks require a category mart.")
        with _transaction(self._connect_read, read_only=True) as conn:
            entry = self._require_current(conn, version, category_policy_sha256)
            if entry.data_as_of is None:
                raise PublicationConflict("Requested release has no source watermark.")
            return entry.data_as_of
