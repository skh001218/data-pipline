"""Service-only PostgreSQL publication and registration for a daily mart."""

import json
import re
from collections.abc import Callable, Iterable
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from hashlib import sha256
from uuid import uuid4

from psycopg import Connection, IsolationLevel, sql
from psycopg.errors import UndefinedColumn, UndefinedTable
from psycopg.pq import TransactionStatus
from psycopg.rows import tuple_row

from .local_publication import MartTarget
from .stage2_publication_binding import PublicationEnrollment


type Connect = Callable[[], Connection]
type BeforeCommit = Callable[[], bool | None]
type TotalRow = tuple[str | date, int | Decimal]
type CountRow = tuple[str, dict[str, int]]
type CategoryRow = tuple[str, str, Decimal]

_METRIC_ID = re.compile(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]*")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_MAX_CATEGORY_LENGTH = 100
_MAX_CATEGORY_ROWS = 20_000


class PublicationConflict(ValueError):
    """A provisioned binding, idempotency key or release identity did not match."""


@dataclass(frozen=True)
class PublicationVersion:
    """Exact PostgreSQL release identity, with an opaque ref and content checksum."""

    version: int
    ref: str
    checksum: str

    def __post_init__(self) -> None:
        if (type(self.version) is not int or not 0 < self.version < 2**63
                or not _exact_text(self.ref)
                or type(self.checksum) is not str or not _SHA256.fullmatch(self.checksum)):
            raise ValueError("Invalid Stage 2 publication version.")


@dataclass(frozen=True)
class _Destination:
    enrollment: PublicationEnrollment
    target: MartTarget
    metric_id: str
    measure_names: tuple[str, ...] = ()
    category_column: str | None = None

    def __post_init__(self) -> None:
        if (type(self.enrollment) is not PublicationEnrollment or type(self.target) is not MartTarget
                or self.target.source_id != self.enrollment.source.source_id
                or not _exact_text(self.target.name)
                or type(self.metric_id) is not str or not _METRIC_ID.fullmatch(self.metric_id)):
            raise ValueError("Expected a trusted enrollment and its fixed mart and metric.")
        names = self.measure_names
        if (type(names) is not tuple or any(not _exact_text(name) or name == "day" for name in names)
                or len(set(names)) != len(names)):
            raise ValueError("Expected distinct measurement names that do not collide with day.")
        if self.category_column is not None and (names or not _category_text(self.category_column)):
            raise ValueError("Expected an exact category column in a category-only contract.")

    @property
    def binding(self) -> tuple[str, str, str]:
        return self.target.source_id, self.target.name, self.metric_id

    @property
    def scope(self) -> str:
        scope = "s.singleton AND s.source_id = %s AND s.mart_name = %s AND s.metric_id = %s"
        if self.category_column is not None:
            return scope + " AND s.category_column = %s"
        if self.measure_names:
            return scope + " AND s.measure_names = %s::text[]"
        # The legacy table has no contract column. Reject a count binding
        # even when an operation only reads or updates the release pointers.
        return scope + " AND (pg_catalog.to_jsonb(s) -> 'measure_names') IS NULL"

    @property
    def scope_params(self) -> tuple[str | list[str], ...]:
        if self.category_column is not None:
            return (*self.binding, self.category_column)
        if self.measure_names:
            return (*self.binding, list(self.measure_names))
        return self.binding

    @property
    def source_stamp(self) -> str:
        source = self.enrollment.source
        return json.dumps((source.version, source.relation, source.silver_identity))

    def sql(self, statement: str, **parts: sql.Composable) -> sql.Composed:
        schema = self.enrollment.gold_target
        prefix = "stage2_category" if self.category_column is not None else "stage2"
        return sql.SQL(statement).format(
            state=sql.Identifier(schema, f"{prefix}_state"),
            versions=sql.Identifier(schema, f"{prefix}_versions"),
            daily=sql.Identifier(schema, f"{prefix}_daily"),
            **parts,
        )


def _exact_text(value: object) -> bool:
    return type(value) is str and bool(value) and value.isprintable() and value == value.strip()


def _category_text(value: object) -> bool:
    return type(value) is str and len(value) <= _MAX_CATEGORY_LENGTH and _exact_text(value)


@contextmanager
def _transaction(connect: Connect, *, read_only: bool):
    with connect() as conn:
        if conn.info.transaction_status != TransactionStatus.IDLE:
            raise ValueError("Connection callback must return a fresh idle connection.")
        conn.row_factory = tuple_row
        conn.isolation_level = IsolationLevel.READ_COMMITTED
        conn.read_only = read_only
        with conn.transaction():
            conn.execute("SET LOCAL search_path TO pg_catalog")
            yield conn


def provision_stage2_gold_store(
    enrollment: PublicationEnrollment,
    *,
    target: MartTarget,
    metric_id: str,
    connect: Connect,
    measure_names: tuple[str, ...] = (),
    category_column: str | None = None,
) -> None:
    """Install the storage contract once, through a trusted provisioning connection.

    The operator supplies a dedicated, already allocated gold schema for this
    source, and a role with USAGE and CREATE in that schema. The transaction
    installs three tables and their constraints and seeds the singleton binding.
    A collision at any table name fails the whole installation. The operator
    can run the same DDL and binding insert as part of server provisioning.
    Nonempty measure_names provisions an ordered count contract in a fresh
    schema dedicated to the enrolled source.
    category_column provisions the separate daily category total tables in
    the enrolled schema.
    """
    dest = _Destination(enrollment, target, metric_id, measure_names, category_column)
    with _transaction(connect, read_only=False) as conn:
        category_metadata = sql.SQL("")
        if category_column is not None:
            category_metadata = sql.SQL("""
                , data_as_of timestamptz CHECK (pg_catalog.isfinite(data_as_of))
                , category_policy_sha256 text COLLATE pg_catalog."C"
                    CHECK (category_policy_sha256 ~ '^[0-9a-f]{64}$')
            """)
        conn.execute(dest.sql("""
            CREATE TABLE {versions} (
                version bigint PRIMARY KEY CHECK (version > 0),
                ref text NOT NULL UNIQUE,
                checksum text NOT NULL,
                idempotency_key text NOT NULL UNIQUE,
                source_stamp text NOT NULL{category_metadata}
            )
        """, category_metadata=category_metadata))
        if category_column is not None:
            _provision_categories(conn, dest)
            return
        if measure_names:
            _provision_counts(conn, dest)
            return
        conn.execute(dest.sql("""
            CREATE TABLE {daily} (
                version bigint NOT NULL REFERENCES {versions} (version),
                day date NOT NULL,
                total numeric NOT NULL,
                PRIMARY KEY (version, day)
            )
        """))
        conn.execute(dest.sql("""
            CREATE TABLE {state} (
                singleton boolean PRIMARY KEY DEFAULT TRUE CHECK (singleton),
                source_id text NOT NULL,
                mart_name text NOT NULL,
                metric_id text NOT NULL,
                committed_version bigint REFERENCES {versions} (version),
                registered_version bigint REFERENCES {versions} (version)
            )
        """))
        conn.execute(dest.sql("""
            INSERT INTO {state} (source_id, mart_name, metric_id) VALUES (%s, %s, %s)
        """), dest.binding)


def _provision_categories(conn: Connection, dest: _Destination) -> None:
    conn.execute(dest.sql("""
        CREATE TABLE {daily} (
            version bigint NOT NULL REFERENCES {versions} (version),
            day date NOT NULL,
            category text COLLATE pg_catalog."C" NOT NULL CHECK (
                char_length(category) BETWEEN 1 AND {max_length}
                AND category = btrim(category) AND category !~ '[[:cntrl:]]'
            ),
            total numeric NOT NULL CHECK (total > '-Infinity'::numeric AND total < 'Infinity'::numeric),
            PRIMARY KEY (version, day, category)
        )
    """, max_length=sql.Literal(_MAX_CATEGORY_LENGTH)))
    conn.execute(dest.sql("""
        CREATE TABLE {state} (
            singleton boolean PRIMARY KEY DEFAULT TRUE CHECK (singleton),
            source_id text NOT NULL,
            mart_name text NOT NULL,
            metric_id text NOT NULL,
            category_column text COLLATE pg_catalog."C" NOT NULL CHECK (category_column = {contract}),
            committed_version bigint REFERENCES {versions} (version),
            registered_version bigint REFERENCES {versions} (version)
        )
    """, contract=sql.Literal(dest.category_column)))
    conn.execute(dest.sql("""
        INSERT INTO {state} (source_id, mart_name, metric_id, category_column)
        VALUES (%s, %s, %s, %s)
    """), dest.scope_params)


def _provision_counts(conn: Connection, dest: _Destination) -> None:
    whole_counts = sql.SQL(", ").join(
        sql.SQL("trunc(counts[{}])").format(sql.Literal(index))
        for index in range(1, len(dest.measure_names) + 1)
    )
    conn.execute(dest.sql("""
        CREATE TABLE {daily} (
            version bigint NOT NULL REFERENCES {versions} (version),
            day date NOT NULL,
            counts numeric[] NOT NULL CHECK (
                counts = ARRAY[{whole_counts}]
                AND (0 <= ALL (counts) AND 'Infinity'::numeric > ALL (counts)) IS TRUE
            ),
            PRIMARY KEY (version, day)
        )
    """, whole_counts=whole_counts))
    conn.execute(dest.sql("""
        CREATE TABLE {state} (
            singleton boolean PRIMARY KEY DEFAULT TRUE CHECK (singleton),
            source_id text NOT NULL,
            mart_name text NOT NULL,
            metric_id text NOT NULL,
            measure_names text[] COLLATE pg_catalog."C" NOT NULL
                CHECK (measure_names = {contract}::text[]),
            committed_version bigint REFERENCES {versions} (version),
            registered_version bigint REFERENCES {versions} (version)
        )
    """, contract=sql.Literal(list(dest.measure_names))))
    conn.execute(dest.sql("""
        INSERT INTO {state} (source_id, mart_name, metric_id, measure_names)
        VALUES (%s, %s, %s, %s)
    """), dest.scope_params)


def create_stage2_gold_store(
    enrollment: PublicationEnrollment,
    *,
    target: MartTarget,
    metric_id: str,
    connect_read: Connect,
    connect_write: Connect,
    measure_names: tuple[str, ...] = (),
    category_column: str | None = None,
) -> "Stage2GoldStore":
    """Bind a service instance to one server-provisioned mart and metric.

    Each callback returns a fresh idle psycopg connection to the same database.
    Both roles need database CONNECT and USAGE on the enrolled schema. The
    reader needs SELECT on all three tables. The writer needs SELECT on state
    and versions, INSERT on versions and daily, and UPDATE on the two state
    pointer columns. Keep ownership and schema CREATE with provisioning and
    keep these connections inside the service. The service callers check
    actor authorization and only supply reviewed and validated daily rows.
    Count clients must supply the same ordered measure_names used to provision
    the enrolled schema. Category clients must supply its exact category_column.
    """
    dest = _Destination(enrollment, target, metric_id, measure_names, category_column)
    return Stage2GoldStore(dest, connect_read, connect_write)


def _calendar_day(day: str | date) -> date:
    if type(day) is str:
        canonical_day = date.fromisoformat(day)
        if canonical_day.isoformat() != day:
            raise ValueError("Expected a canonical ISO day.")
        return canonical_day
    if type(day) is not date:
        raise ValueError("Expected one row per calendar day.")
    return day


def _daily_rows(rows: Iterable[TotalRow | CountRow]) -> list[tuple[date, Decimal]]:
    daily: dict[date, Decimal] = {}
    for day, total in rows:
        day = _calendar_day(day)
        if day in daily:
            raise ValueError("Expected one row per calendar day.")
        if type(total) not in (int, Decimal) or not Decimal(total).is_finite():
            raise ValueError("Expected a finite, exact daily total.")
        daily[day] = Decimal(total)
    return sorted(daily.items())


def _count_rows(
    rows: Iterable[TotalRow | CountRow], measure_names: tuple[str, ...],
) -> list[tuple[date, list[Decimal]]]:
    expected = set(measure_names)
    daily: dict[date, list[Decimal]] = {}
    for day, measures in rows:
        if type(day) is not str:
            raise ValueError("Expected a canonical ISO day.")
        day = _calendar_day(day)
        if day in daily:
            raise ValueError("Expected one row per calendar day.")
        if (type(measures) is not dict or any(type(name) is not str for name in measures)
                or measures.keys() != expected):
            raise ValueError("Expected exactly the configured measurement names.")
        values = [measures[name] for name in measure_names]
        if any(type(value) is not int or value < 0 for value in values):
            raise ValueError("Expected nonnegative integer counts.")
        daily[day] = [Decimal(value) for value in values]
    return sorted(daily.items())


def _category_rows(rows: Iterable[CategoryRow]) -> list[tuple[date, str, Decimal]]:
    daily: dict[tuple[date, str], Decimal] = {}
    for row in rows:
        if type(row) is not tuple or len(row) != 3:
            raise ValueError("Expected a tuple of ISO day, category and total.")
        day, category, total = row
        if type(day) is not str:
            raise ValueError("Expected a canonical ISO day.")
        if not _category_text(category):
            raise ValueError(f"Expected an exact category of 1 to {_MAX_CATEGORY_LENGTH} characters.")
        key = _calendar_day(day), category
        if key in daily:
            raise ValueError("Expected one row per calendar day and category.")
        if type(total) is not Decimal or not total.is_finite():
            raise ValueError("Expected a finite Decimal category total.")
        daily[key] = total
    return [(day, category, total) for (day, category), total in sorted(daily.items())]


def _recheck(before_commit: BeforeCommit) -> None:
    # As in LocalMartStore, a recheck can raise to abort immediately before activation.
    result = before_commit()
    if result is not None and result is not True:
        raise PermissionError("Stage 2 commit authorization denied.")


def _execute_scoped(conn: Connection, query: sql.Composed, params: tuple):
    try:
        return conn.execute(query, params)
    except (UndefinedColumn, UndefinedTable) as exc:
        raise PublicationConflict("Stage 2 storage uses a different measurement mode.") from exc


class Stage2GoldStore:
    """Publish and register through the fixed server binding."""

    def __init__(self, dest: _Destination, connect_read: Connect, connect_write: Connect) -> None:
        self._dest = dest
        self._connect_read = connect_read
        self._connect_write = connect_write

    def _check_target(self, target: MartTarget) -> None:
        if type(target) is not MartTarget or target != self._dest.target:
            raise PublicationConflict("Mart target differs from the provisioned target.")

    def _state(
        self, conn: Connection, *, lock: bool = False, current_source_only: bool = True,
    ) -> tuple[PublicationVersion | None, int | None]:
        if lock:
            # After waiting for another writer, read its receipt in a fresh
            # statement snapshot, which includes the newly inserted version.
            locked = _execute_scoped(conn, self._dest.sql("""
                SELECT 1 FROM {state} AS s WHERE """ + self._dest.scope + " FOR UPDATE"
            ), self._dest.scope_params).fetchone()
            if locked is None:
                raise PublicationConflict("Stage 2 destination binding is missing or differs.")
        query = self._dest.sql("""
            SELECT v.version, v.ref, v.checksum, s.registered_version, v.source_stamp
            FROM {state} AS s
            LEFT JOIN {versions} AS v ON v.version = s.committed_version
            WHERE """ + self._dest.scope)
        row = _execute_scoped(conn, query, self._dest.scope_params).fetchone()
        if row is None:
            raise PublicationConflict("Stage 2 destination binding is missing or differs.")
        version, ref, checksum, registered, source_stamp = row
        if version is None or (current_source_only and source_stamp != self._dest.source_stamp):
            return None, registered
        return PublicationVersion(version, ref, checksum), registered

    def publish(
        self,
        target: MartTarget,
        rows: Iterable[TotalRow],
        *,
        before_commit: BeforeCommit,
        idempotency_key: str,
    ) -> PublicationVersion:
        """Atomically insert checked daily rows and advance the committed pointer.

        Use a stable server key for retries of the same approved operation.
        A replay with the same rows and enrolled source revision returns its
        original receipt, without changing either pointer. The recheck runs
        under the writer lock just before commit, including on a replay. It
        may raise on denial or return False. Success is None or True. Retry
        an uncertain commit with the same key and authorization recheck.
        """
        if self._dest.measure_names:
            raise ValueError("Count stores require publish_and_register.")
        if self._dest.category_column is not None:
            raise ValueError("Category stores require publish_and_register.")
        return self._publish(
            target, rows, before_commit=before_commit, idempotency_key=idempotency_key, register_release=False,
        )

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
        """Commit checked rows and both pointers in one transaction.

        The authorization callback runs under the writer lock before writes
        and again just before commit. It may raise or return False to deny.
        A retry returns the original receipt. If that release is still the
        head, it completes registration when needed. A superseded receipt
        leaves both pointers as they were.
        Count rows pair a canonical ISO day with a dict of configured counts.
        Category rows contain an ISO day, exact category text and Decimal total.
        A category publication may record an explicit source watermark as data_as_of.
        category_policy_sha256 attests the category policy used for the release.
        """
        return self._publish(
            target, rows, before_commit=before_commit, idempotency_key=idempotency_key, register_release=True,
            data_as_of=data_as_of, category_policy_sha256=category_policy_sha256,
        )

    def _publish(
        self,
        target: MartTarget,
        rows: Iterable[TotalRow | CountRow | CategoryRow],
        *,
        before_commit: BeforeCommit,
        idempotency_key: str,
        register_release: bool,
        data_as_of: datetime | None = None,
        category_policy_sha256: str | None = None,
    ) -> PublicationVersion:
        self._check_target(target)
        if not _exact_text(idempotency_key):
            raise ValueError("Expected a server idempotency key.")
        category_column = self._dest.category_column
        if category_policy_sha256 is not None and (
            category_column is None or type(category_policy_sha256) is not str
            or not _SHA256.fullmatch(category_policy_sha256)
        ):
            raise ValueError("Expected a lowercase SHA-256 policy digest for a category store.")
        if data_as_of is not None:
            if category_column is None or not isinstance(data_as_of, datetime) or data_as_of.utcoffset() is None:
                raise ValueError("Expected a timezone-aware source watermark for a category store.")
            data_as_of = data_as_of.astimezone(UTC)
        measure_names = self._dest.measure_names
        if category_column is not None:
            daily = _category_rows(rows)
            payload = (
                "categories", category_column, category_policy_sha256,
                data_as_of.isoformat() if data_as_of is not None else None,
                [(day.isoformat(), category, str(total)) for day, category, total in daily],
            )
            columns = ("day", "category", "total")
        elif measure_names:
            daily = _count_rows(rows, measure_names)
            payload = ("counts", measure_names, [(day.isoformat(), list(map(str, counts))) for day, counts in daily])
            columns = ("day", "counts")
        else:
            daily = _daily_rows(rows)
            # Use sorted date and exact decimal text to preserve the checked numeric scale.
            payload = [(day.isoformat(), str(total)) for day, total in daily]
            columns = ("day", "total")
        checksum = sha256(json.dumps(payload, separators=(",", ":")).encode()).hexdigest()
        source_stamp = self._dest.source_stamp

        with _transaction(self._connect_write, read_only=False) as conn:
            committed, registered = self._state(conn, lock=True, current_source_only=False)
            prior = conn.execute(self._dest.sql("""
                SELECT version, ref, checksum, source_stamp
                FROM {versions} WHERE idempotency_key = %s
            """), (idempotency_key,)).fetchone()
            if register_release:
                _recheck(before_commit)
            if prior is None:
                release = PublicationVersion(1 if committed is None else committed.version + 1, uuid4().hex, checksum)
                version_columns = ("version", "ref", "checksum", "idempotency_key", "source_stamp")
                version_values = (release.version, release.ref, release.checksum, idempotency_key, source_stamp)
                if category_column is not None:
                    version_columns += ("data_as_of", "category_policy_sha256")
                    version_values += (data_as_of, category_policy_sha256)
                conn.execute(self._dest.sql("""
                    INSERT INTO {versions} ({columns}) VALUES ({values})
                """, columns=sql.SQL(", ").join(map(sql.Identifier, version_columns)),
                    values=sql.SQL(", ").join(sql.Placeholder() * len(version_columns))), version_values)
                with conn.cursor() as cursor:
                    cursor.executemany(self._dest.sql("""
                        INSERT INTO {daily} (version, {columns}) VALUES (%s, {values})
                    """, columns=sql.SQL(", ").join(map(sql.Identifier, columns)),
                        values=sql.SQL(", ").join(sql.Placeholder() * len(columns))),
                        ((release.version, *row) for row in daily))
                conn.execute(self._dest.sql("""
                    UPDATE {state} SET committed_version = %s WHERE singleton
                """), (release.version,))
                committed = release
            else:
                version, ref, prior_checksum, prior_source = prior
                if prior_checksum != checksum or prior_source != source_stamp:
                    raise PublicationConflict("Idempotency key was used for different publication inputs.")
                release = PublicationVersion(version, ref, prior_checksum)
            if register_release and release == committed:
                self._register_current(conn, release, registered)
            _recheck(before_commit)
        return release

    def read_committed(self, target: MartTarget) -> PublicationVersion | None:
        """Read the committed receipt for the enrolled revision, even before registration."""
        self._check_target(target)
        with _transaction(self._connect_read, read_only=True) as conn:
            committed, _ = self._state(conn)
            return committed

    def register(
        self, target: MartTarget, version: PublicationVersion, *, before_commit: BeforeCommit,
    ) -> PublicationVersion:
        """Explicitly register the fixed metric against the exact current receipt."""
        self._check_target(target)
        with _transaction(self._connect_write, read_only=False) as conn:
            committed, registered = self._state(conn, lock=True)
            if type(version) is not PublicationVersion or version != committed:
                raise PublicationConflict("Only the exact committed release may be registered.")
            self._register_current(conn, version, registered)
            _recheck(before_commit)
        return version

    def _register_current(self, conn: Connection, release: PublicationVersion, registered: int | None) -> None:
        if registered != release.version:
            conn.execute(self._dest.sql("""
                UPDATE {state} SET registered_version = %s WHERE singleton
            """), (release.version,))

    def read_registered(self, metric_id: str) -> PublicationVersion | None:
        """Resolve the fixed metric only while its registration matches the current receipt."""
        if type(metric_id) is not str or metric_id != self._dest.metric_id:
            return None
        with _transaction(self._connect_read, read_only=True) as conn:
            committed, registered = self._state(conn)
            if committed is not None and registered == committed.version:
                return committed
            return None

    def read_rows(
        self, version: PublicationVersion, start: date, end: date,
    ) -> list[dict[str, date | Decimal | int]]:
        """Read exact registered daily rows in the inclusive range, ordered by day.

        The receipt and matching pointers are checked in the same snapshot as
        the rows. A stale or mismatched receipt raises PublicationConflict.
        """
        if self._dest.category_column is not None:
            raise PublicationConflict("Category stores require read_category_rows.")
        measure_names = self._dest.measure_names
        value = sql.Identifier("counts" if measure_names else "total")
        rows = self._read_release(version, sql.SQL("d.day, d.{}").format(value), period=(start, end))
        if measure_names:
            return [
                {"day": day, **dict(zip(measure_names, map(int, counts), strict=True))}
                for day, counts in rows if day is not None
            ]
        return [{"day": day, "total": total} for day, total in rows if day is not None]

    def read_category_rows(
        self, version: PublicationVersion, start: date, end: date, *, category_policy_sha256: str | None = None,
    ) -> list[dict[str, date | str | Decimal]]:
        """Read up to 20,000 category totals for the exact registered release and policy.

        Both dates are inclusive. An omitted policy digest matches only a
        release published without a policy attestation.
        """
        if self._dest.category_column is None:
            raise PublicationConflict("Category rows require a category store.")
        rows = self._read_release(
            version, sql.SQL("d.day, d.category, d.total"), period=(start, end),
            category_policy_sha256=category_policy_sha256,
        )
        if len(rows) > _MAX_CATEGORY_ROWS:
            raise PublicationConflict("Requested release exceeds the category row limit.")
        return [{"day": day, "category": category, "total": total} for day, category, total in rows if day is not None]

    def read_data_as_of(self, version: PublicationVersion, *, category_policy_sha256: str | None = None) -> datetime:
        """Read the explicit source watermark for the exact registered release and policy.

        A missing watermark raises PublicationConflict.
        """
        if self._dest.category_column is None:
            raise PublicationConflict("Source watermarks require a category store.")
        [(data_as_of,)] = self._read_release(
            version, sql.SQL("v.data_as_of"), category_policy_sha256=category_policy_sha256,
        )
        if data_as_of is None:
            raise PublicationConflict("Requested release has no source watermark.")
        return data_as_of

    def _read_release(
        self, version: PublicationVersion, values: sql.Composable, *, period: tuple[date, date] | None = None,
        category_policy_sha256: str | None = None,
    ) -> list[tuple]:
        if type(version) is not PublicationVersion:
            raise ValueError("Expected an exact Stage 2 receipt.")
        date_params = ()
        daily_join = order_by = policy_guard = sql.SQL("")
        policy_params = ()
        if self._dest.category_column is not None:
            if category_policy_sha256 is not None and (
                type(category_policy_sha256) is not str or not _SHA256.fullmatch(category_policy_sha256)
            ):
                raise ValueError("Expected a lowercase SHA-256 policy digest.")
            policy_guard = sql.SQL("AND v.category_policy_sha256 IS NOT DISTINCT FROM %s")
            policy_params = (category_policy_sha256,)
        if period is not None:
            start, end = period
            if type(start) is not date or type(end) is not date or start > end:
                raise ValueError("Expected an ordered range of calendar dates.")
            date_params = period
            daily_join = self._dest.sql("""
                LEFT JOIN {daily} AS d ON d.version = v.version AND d.day BETWEEN %s AND %s
            """)
            order_by = sql.SQL("ORDER BY d.day")
            if self._dest.category_column is not None:
                order_by += sql.SQL(", d.category LIMIT {}").format(sql.Literal(_MAX_CATEGORY_ROWS + 1))
        with _transaction(self._connect_read, read_only=True) as conn:
            rows = _execute_scoped(conn, self._dest.sql("""
                SELECT {values} FROM {state} AS s
                JOIN {versions} AS v ON v.version = s.committed_version AND v.version = s.registered_version
                {daily_join}
                WHERE """ + self._dest.scope + """
                AND v.version = %s AND v.ref COLLATE pg_catalog."C" = %s
                AND v.checksum COLLATE pg_catalog."C" = %s
                AND v.source_stamp COLLATE pg_catalog."C" = %s
                {policy_guard}
                {order_by}
            """, values=values, daily_join=daily_join, policy_guard=policy_guard, order_by=order_by),
                (*date_params, *self._dest.scope_params, version.version, version.ref, version.checksum,
                 self._dest.source_stamp, *policy_params)).fetchall()
            if not rows:
                raise PublicationConflict("Requested release is unavailable or no longer registered.")
            return rows
