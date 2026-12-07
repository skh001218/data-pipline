"""Build F-36 stage data from an isolated synthetic SQLite execution."""

from contextlib import closing
from hashlib import sha256
import json
import sqlite3
from time import monotonic

from db_explorer.mart_build_sql import BuildSqlArtifacts, PublicationHead, build_sql_receipt
from nl_mart import sql_sample
from nl_mart.sql_allowlist import SqlRejected, parse_select


_PAID_MONTH = (
    b"WHERE occurred_at >= '2026-11-01 00:00:00' AND occurred_at < '2026-12-01 00:00:00' "
    b"AND status = 'paid'"
)
APPROVED_SQL = (
    b"SELECT '2026-11' AS month, SUM(amount_minor) AS revenue,\r\n"
    b"  COUNT(DISTINCT customer_id) AS unique_customers, COUNT(order_id) AS order_count,\r\n"
    b"  COUNT(DISTINCT customer_id) * 1.0 / COUNT(order_id) AS unique_share\r\n"
    b"FROM orders " + _PAID_MONTH + b";\r\n"
)
CROSS_SQL = (
    b"WITH buyers AS (SELECT customer_id AS buyer, SUM(amount_minor) AS amount, COUNT(order_id) AS orders_n "
    b"FROM orders " + _PAID_MONTH + b" GROUP BY customer_id)\n"
    b"SELECT '2026-11' AS month, SUM(amount) AS revenue, COUNT(buyer) AS unique_customers, "
    b"SUM(orders_n) AS order_count, COUNT(buyer) * 1.0 / SUM(orders_n) AS unique_share FROM buyers;\n"
)


def _canonical(value: dict) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _sha256(raw: bytes) -> str:
    return sha256(raw).hexdigest()


def _validate_primary(primary: bytes) -> None:
    """Run the primary-only fixture against the same source oracle as the paired sample."""
    parsed = parse_select(primary)
    if parsed.columns != sql_sample.COLUMNS:
        raise SqlRejected("result_columns")
    statement = primary.decode("ascii")

    try:
        with closing(sqlite3.connect(":memory:")) as db:
            db.setconfig(sqlite3.SQLITE_DBCONFIG_DEFENSIVE, True)
            db.setconfig(sqlite3.SQLITE_DBCONFIG_TRUSTED_SCHEMA, False)
            db.setconfig(sqlite3.SQLITE_DBCONFIG_ENABLE_LOAD_EXTENSION, False)
            db.execute("PRAGMA temp_store = MEMORY")
            db.executescript(sql_sample.SCHEMA)
            db.executemany("INSERT INTO orders VALUES (?, ?, ?, ?, ?)", sql_sample.ORDERS)
            db.executemany("INSERT INTO order_tags VALUES (?, ?)", sql_sample.TAGS)
            db.commit()
            db.execute("PRAGMA query_only = ON")
            db.set_authorizer(sql_sample._authorize)

            deadline = monotonic() + sql_sample.TIMEOUT
            steps = 0

            def expired():
                nonlocal steps
                steps += 100
                return steps >= sql_sample.MAX_VM_STEPS or monotonic() >= deadline

            db.set_progress_handler(expired, 100)
            sql_sample._plan(db, statement, parsed)
            rows = sql_sample._sample_rows(db, statement)
            if monotonic() >= deadline:
                raise SqlRejected("sample_timeout")
    except sqlite3.Error as error:
        code = "sample_timeout" if getattr(error, "sqlite_errorcode", None) == sqlite3.SQLITE_INTERRUPT else "sqlite_rejected"
        raise SqlRejected(code) from None

    if rows != (sql_sample._source_total(),):
        raise SqlRejected("sample_difference")


def build_custom_sql_fixture(
    *,
    connection_id: str,
    binding_id: str,
    mart_id: str,
    adapter_revision: str,
    context: dict,
    candidate_ref: str,
    source_config: bytes,
    approved_sql: bytes,
    approved_sql_sha256: str,
    cross_sql: bytes | None = None,
) -> dict[str, str]:
    """Execute the synthetic monthly sample and return data for the verifier's ctl writes.

    The caller supplies the exact registered source config and its approval's SQL
    digest, plus the identity of the disposable ctl publication.
    """
    if type(approved_sql) is not bytes or _sha256(approved_sql) != approved_sql_sha256:
        raise SqlRejected("approval_bytes_changed")
    if type(context) is not dict:
        raise ValueError("invalid fixture context")
    context = json.loads(_canonical(context))
    generation = _sha256(_canonical(context).encode("utf-8"))

    if cross_sql is None:
        _validate_primary(approved_sql)
    else:
        sql_sample.validate_sample(approved_sql, cross_sql)

    head = PublicationHead(connection_id, binding_id, mart_id, generation, candidate_ref, "custom", adapter_revision)
    artifacts = BuildSqlArtifacts(source_config, "sqlite", "full", full_sql=approved_sql, cross_sql=cross_sql)
    receipt = build_sql_receipt(head, artifacts)
    quality_body = _canonical({
        "context": context, "stage": "check_quality", "parent": candidate_ref,
        "payload": {"passed": True, "candidate_ref": candidate_ref},
    })
    quality_ref = _sha256(quality_body.encode("utf-8"))
    publish_body = _canonical({
        "context": context, "stage": "publish", "parent": quality_ref,
        "payload": {"version": candidate_ref, "custom_build_sql": {
            "receipt_sha256": receipt,
            "cross_sql": cross_sql.decode("ascii") if cross_sql is not None else None,
        }},
    })
    return {
        "generation": generation, "candidate_ref": candidate_ref,
        "quality_ref": quality_ref, "quality_body": quality_body,
        "publish_ref": _sha256(publish_body.encode("utf-8")), "publish_body": publish_body,
    }
