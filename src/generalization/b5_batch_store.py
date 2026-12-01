"""Durable B5 stage records and the existing daily Gold/applied write boundary."""

from contextlib import contextmanager


POSTGRES_STAGE_DDL = """
CREATE TABLE b5_fixture.refresh_stage (
    dag_id text NOT NULL, run_id text NOT NULL, stage text NOT NULL,
    ref text UNIQUE NOT NULL, body text NOT NULL,
    PRIMARY KEY (dag_id, run_id, stage)
);
CREATE TABLE b5_fixture.refresh_head (
    singleton integer PRIMARY KEY CHECK (singleton = 1), version text
);
INSERT INTO b5_fixture.refresh_head VALUES (1, NULL);
"""


class PostgresStore:
    """Use a dedicated idle psycopg connection to the B5 fixture database."""

    def __init__(self, connect, *, fixture_schema="b5_fixture"):
        if fixture_schema not in {"b5_fixture", "b5_file_fixture"}:
            raise ValueError("unknown B5 fixture schema")
        self.connect = connect
        self.fixture_schema = fixture_schema

    @contextmanager
    def transaction(self):
        with self.connect() as conn, conn.transaction():
            conn.execute("SET LOCAL search_path = pg_catalog, pg_temp")
            conn.execute("SET LOCAL lock_timeout = '5s'")
            conn.execute("SET LOCAL statement_timeout = '120s'")
            tx = StageTransaction(conn, postgres=True, fixture_schema=self.fixture_schema)
            tx.lock_head()
            yield tx


class StageTransaction:
    def __init__(self, connection, *, postgres=False, fixture_schema="b5_fixture"):
        self.connection = connection
        self.prefix = f"{fixture_schema}." if postgres else ""
        self.postgres = postgres

    def execute(self, sql, params=()):
        if self.postgres:
            sql = sql.replace("?", "%s")
        return self.connection.execute(sql.format(table=self.prefix), params)

    def lock_head(self):
        sql = "SELECT version FROM {table}refresh_head WHERE singleton = 1"
        if self.postgres:
            sql += " FOR UPDATE"
        if self.execute(sql).fetchone() is None:
            raise RuntimeError("B5 publication head is missing")

    def load(self, dag_id, run_id, stage):
        return self.execute(
            "SELECT ref, body FROM {table}refresh_stage WHERE dag_id = ? AND run_id = ? AND stage = ?",
            (dag_id, run_id, stage),
        ).fetchone()

    def save(self, dag_id, run_id, stage, ref, body):
        self.execute(
            "INSERT INTO {table}refresh_stage (dag_id, run_id, stage, ref, body) VALUES (?, ?, ?, ?, ?)",
            (dag_id, run_id, stage, ref, body),
        )

    def published(self):
        version, = self.execute(
            "SELECT version FROM {table}refresh_head WHERE singleton = 1"
        ).fetchone()
        gold = [[str(day), count, amount] for day, count, amount in self.execute(
            "SELECT event_day, event_count, amount_minor_sum FROM {table}gold ORDER BY event_day"
        )]
        keys = sorted(key for (key,) in self.execute("SELECT event_id FROM {table}applied"))
        return {"version": version, "gold": gold, "applied": keys}

    def lock_targets(self):
        if self.postgres:
            self.execute("LOCK TABLE {table}gold, {table}applied IN SHARE ROW EXCLUSIVE MODE")

    def publish(self, version, days, rows, pending):
        # B5's affected-day replacement and applied-ID inserts share the head/receipt transaction.
        for day in days:
            self.execute("DELETE FROM {table}gold WHERE event_day = ?", (day,))
        for row in rows:
            self.execute("INSERT INTO {table}gold VALUES (?, ?, ?)", row)
        for key in pending:
            self.execute("INSERT INTO {table}applied VALUES (?)", (key,))
        self.execute("UPDATE {table}refresh_head SET version = ? WHERE singleton = 1", (version,))
