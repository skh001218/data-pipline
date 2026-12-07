"""Opt-in ctl binding for the private B5 PostgreSQL batch worker."""

from contextlib import contextmanager
from datetime import datetime
from hashlib import sha256
import json
import os
from uuid import UUID

from psycopg.types.json import Jsonb

from .b2_capture import OVERLAP
from .b5_batch_backend import MART, _digest
from .b5_batch_runtime import CONFIG_FILE, CONFIG_SHA256, REVISION, ROOT_ENV, PrivatePostgres
from .b5_build_sql_evidence import read_published_build_sql as _read_build_sql
from .b5_convergence import (
    PostgresDataRefresh, _read_private, approval_scope, make_refresh, postgres_policy_sha256,
)
from .cli import _load
from .source_v2.validator import validate


SOURCE = "rees46"
TABLE = "b2.app_events"
DAG = "batch_refresh"
LINKED_RUNTIME = "generalization.b5_batch_ctl:make_linked_runtime"

# Install once as the owner of a new isolated fixture, after the B5 and Silver tables.
CTL_DDL = """
CREATE SCHEMA ctl;
CREATE TABLE ctl.source_registry (
    binding_id text PRIMARY KEY,
    source_id text NOT NULL,
    source_table text NOT NULL,
    system_identifier text NOT NULL,
    source_config_sha256 text NOT NULL,
    model_config_sha256 text NOT NULL,
    input_version text NOT NULL,
    capture_method text NOT NULL DEFAULT 'incremental' CHECK (capture_method = 'incremental'),
    state text NOT NULL DEFAULT 'capturing',
    last_published_at timestamptz,
    UNIQUE (source_id, source_table)
);
CREATE TABLE ctl.capture_run (
    binding_id text REFERENCES ctl.source_registry,
    generation text,
    bronze_ref text UNIQUE NOT NULL REFERENCES b5_fixture.refresh_stage(ref),
    base_head jsonb NOT NULL,
    bronze_head jsonb NOT NULL,
    watermark_before timestamptz,
    watermark timestamptz,
    overlap_seconds integer NOT NULL,
    baseline_rows integer NOT NULL,
    added_rows integer NOT NULL,
    committed_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
    PRIMARY KEY (binding_id, generation)
);
CREATE TABLE ctl.capture_position (
    binding_id text PRIMARY KEY,
    generation text NOT NULL,
    FOREIGN KEY (binding_id, generation) REFERENCES ctl.capture_run
);
CREATE TABLE ctl.refresh_run (
    binding_id text,
    generation text,
    silver_run text NOT NULL REFERENCES silver.b5_data_path_runs,
    silver_ref text UNIQUE NOT NULL REFERENCES b5_fixture.refresh_stage(ref),
    affected_days jsonb,
    pending_keys integer,
    candidate_ref text UNIQUE REFERENCES b5_fixture.refresh_stage(ref),
    quality_ref text UNIQUE REFERENCES b5_fixture.refresh_stage(ref),
    quality_passed boolean,
    publish_ref text UNIQUE REFERENCES b5_fixture.refresh_stage(ref),
    published_at timestamptz,
    PRIMARY KEY (binding_id, generation),
    UNIQUE (binding_id, generation, candidate_ref),
    FOREIGN KEY (binding_id, generation) REFERENCES ctl.capture_run
);
CREATE TABLE ctl.mart_registry (
    binding_id text REFERENCES ctl.source_registry,
    mart_id text NOT NULL,
    operation text NOT NULL,
    adapter_revision text NOT NULL,
    published_generation text,
    published_version text,
    PRIMARY KEY (binding_id, mart_id),
    FOREIGN KEY (binding_id, published_generation, published_version)
        REFERENCES ctl.refresh_run (binding_id, generation, candidate_ref),
    CHECK ((published_generation IS NULL) = (published_version IS NULL))
);
GRANT USAGE ON SCHEMA ctl TO b5_stage_writer;
GRANT SELECT ON ALL TABLES IN SCHEMA ctl TO b5_stage_writer;
GRANT INSERT ON ctl.source_registry, ctl.capture_run, ctl.capture_position,
    ctl.refresh_run, ctl.mart_registry TO b5_stage_writer;
GRANT UPDATE (state, last_published_at) ON ctl.source_registry TO b5_stage_writer;
GRANT UPDATE (generation) ON ctl.capture_position TO b5_stage_writer;
GRANT UPDATE (affected_days, pending_keys, candidate_ref, quality_ref, quality_passed,
              publish_ref, published_at) ON ctl.refresh_run TO b5_stage_writer;
GRANT UPDATE (published_generation, published_version) ON ctl.mart_registry TO b5_stage_writer;
"""


def read_published_build_sql(connection, binding_id, *, published_version=None):
    """Resolve the current publication for this worker's registered B5 mart."""
    return _read_build_sql(connection, binding_id, identity=(SOURCE, TABLE, MART, REVISION),
                           config_digest=CONFIG_SHA256, published_version=published_version)


class CtlStore:
    def __init__(self, store, system_identifier, source_hash, input_version):
        self.store = store
        self.fixture_schema = store.fixture_schema
        self.binding = _digest([system_identifier, SOURCE, TABLE, source_hash, input_version])
        self.source = (self.binding, SOURCE, TABLE, system_identifier, source_hash,
                       CONFIG_SHA256, input_version)

    @contextmanager
    def transaction(self):
        # The existing store has already locked the Gold head when we enter.
        with self.store.transaction() as tx:
            conn = tx.connection
            conn.execute("""
                INSERT INTO ctl.source_registry
                    (binding_id, source_id, source_table, system_identifier,
                     source_config_sha256, model_config_sha256, input_version)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (source_id, source_table) DO NOTHING
            """, self.source)
            registered = conn.execute("""
                SELECT binding_id, source_id, source_table, system_identifier,
                       source_config_sha256, model_config_sha256, input_version
                FROM ctl.source_registry WHERE source_id = %s AND source_table = %s
            """, (SOURCE, TABLE)).fetchone()
            if registered != self.source:
                raise ValueError("B5 ctl source binding changed")
            conn.execute("""
                INSERT INTO ctl.mart_registry (binding_id, mart_id, operation, adapter_revision)
                VALUES (%s, %s, 'aggregate', %s) ON CONFLICT DO NOTHING
            """, (self.binding, MART, REVISION))
            ctl_head, gold_head, silver_head, ctl_silver = conn.execute("""
                SELECT m.published_version, h.version, d.silver_run_id, r.silver_run
                FROM ctl.mart_registry m
                LEFT JOIN ctl.refresh_run r
                  ON (m.binding_id, m.published_generation, m.published_version)
                   = (r.binding_id, r.generation, r.candidate_ref)
                CROSS JOIN b5_fixture.refresh_head h
                CROSS JOIN b5_fixture.data_head d
                WHERE m.binding_id = %s AND m.mart_id = %s
            """, (self.binding, MART)).fetchone()
            if ctl_head != gold_head or silver_head != ctl_silver:
                raise ValueError("B5 ctl publication head differs from Gold or Silver")
            yield CtlTransaction(tx, self.binding)


def _watermark(rows):
    return max((datetime.fromisoformat(row["created_at"]) for row in rows), default=None)


class CtlTransaction:
    def __init__(self, tx, binding):
        self.tx = tx
        self.binding = binding
        self.connection = tx.connection

    def __getattr__(self, name):
        return getattr(self.tx, name)

    def require_capture_base(self, extract):
        for row in extract["proposal"]:
            if (row["source_id"], row["source_table"], row["capture_path"], row["config_sha256"]) != (
                SOURCE, TABLE, "incremental", CONFIG_SHA256
            ):
                raise ValueError("B5 ctl capture row differs from the source binding")
        current = self.connection.execute("""
            SELECT r.bronze_head, r.watermark, r.baseline_rows + r.added_rows
            FROM ctl.capture_position p JOIN ctl.capture_run r USING (binding_id, generation)
            WHERE p.binding_id = %s
        """, (self.binding,)).fetchone()
        baseline = extract["baseline"]
        head = extract["base"]
        if current is None:
            if head[1] is None and not baseline:
                return
        elif current == (head, _watermark(baseline), len(baseline)):
            return
        raise ValueError("B5 ctl checkpoint differs from the extracted Bronze base")

    def save(self, dag_id, run_id, stage, ref, body):
        self.tx.save(dag_id, run_id, stage, ref, body)
        record = json.loads(body)
        payload = record["payload"]
        generation = _digest(record["context"])
        key = (self.binding, generation)
        conn = self.connection
        if stage == "commit_bronze":
            _, extract_body = self.tx.load(dag_id, run_id, "extract")
            extract = json.loads(extract_body)["payload"]
            baseline, rows = extract["baseline"], payload["rows"]
            conn.execute("""
                INSERT INTO ctl.capture_run
                    (binding_id, generation, bronze_ref, base_head, bronze_head, watermark_before,
                     watermark, overlap_seconds, baseline_rows, added_rows)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (*key, ref, Jsonb(extract["base"]), Jsonb(payload["head"]), _watermark(baseline),
                  _watermark(rows), int(OVERLAP.total_seconds()), len(baseline), len(rows) - len(baseline)))
            conn.execute("""
                INSERT INTO ctl.capture_position (binding_id, generation) VALUES (%s, %s)
                ON CONFLICT (binding_id) DO UPDATE SET generation = EXCLUDED.generation
            """, key)
        elif stage == "refresh_silver":
            conn.execute("""
                INSERT INTO ctl.refresh_run (binding_id, generation, silver_run, silver_ref)
                VALUES (%s, %s, %s, %s)
            """, (*key, payload["silver_run"], ref))
        elif stage == "compute_impact":
            self._update_refresh("affected_days = %s, pending_keys = %s",
                                 (Jsonb(payload["days"]), len(payload["pending"])), key)
        elif stage == "refresh_gold":
            self._update_refresh("candidate_ref = %s", (ref,), key)
        elif stage == "check_quality":
            self._update_refresh("quality_ref = %s, quality_passed = %s", (ref, payload["passed"]), key)
        elif stage == "publish":
            self._update_refresh("publish_ref = %s, published_at = transaction_timestamp()", (ref,), key)
            conn.execute("""
                UPDATE ctl.source_registry SET state = 'onboarded', last_published_at = transaction_timestamp()
                WHERE binding_id = %s
            """, (self.binding,))
            conn.execute("""
                UPDATE ctl.mart_registry SET published_generation = %s, published_version = %s
                WHERE binding_id = %s AND mart_id = %s
            """, (generation, payload["version"], self.binding, MART))

    def _update_refresh(self, assignment, values, key):
        updated = self.connection.execute(
            f"UPDATE ctl.refresh_run SET {assignment} WHERE binding_id = %s AND generation = %s",
            (*values, *key),
        )
        if updated.rowcount != 1:
            raise ValueError("B5 ctl refresh generation is missing")


class CtlRefresh(PostgresDataRefresh):
    def _execute(self, tx, stage, context, history):
        if stage == "commit_bronze":
            tx.require_capture_base(history["extract"][1])
        result = super()._execute(tx, stage, context, history)
        if stage == "extract":
            tx.require_capture_base(result)
        return result

    def run_stage(self, stage, *, dag_id, **options):
        if dag_id != DAG:
            raise ValueError("B5 ctl worker requires batch_refresh")
        return super().run_stage(stage, dag_id=dag_id, **options)


def make_runtime():
    """Select the insert-only PostgreSQL ctl worker."""
    return _make_runtime(linked=False)


def make_linked_runtime(*, retail_catalog=None):
    """Select the ctl worker with a pinned, approved D-22 customer binding."""
    return _make_runtime(linked=True, retail_catalog=retail_catalog)


def _customer_binding(root):
    customer = json.loads(_read_private(root / "customer.json"))
    if not isinstance(customer, dict) or set(customer) != {"head", "config_sha256"}:
        raise ValueError("invalid D-22 customer declaration")
    head, digest = customer["head"], customer["config_sha256"]
    if (not isinstance(head, list) or len(head) != 2 or type(head[0]) is not str
            or str(UUID(head[0])) != head[0] or type(head[1]) is not int or head[1] <= 0
            or type(digest) is not str or len(digest) != 64
            or any(char not in "0123456789abcdef" for char in digest)):
        raise ValueError("invalid D-22 customer pin or configuration hash")
    return customer


def _make_runtime(*, linked, retail_catalog=None):
    postgres = PrivatePostgres(os.environ[ROOT_ENV])
    source_file = postgres.root / "source.json"
    source_bytes = _read_private(source_file)
    config = _load(source_bytes)
    if validate(config) or config["source_id"] != SOURCE or config["connection"]["kind"] != "postgres":
        raise ValueError("B5 ctl requires the registered PostgreSQL source")
    declaration = config.get("tables", {}).get(TABLE, {})
    expected = {"role": "event_stream", "key": "event_id", "time": "created_at",
                "capture": "incremental", "overlap_minutes": int(OVERLAP.total_seconds()) // 60}
    if any(declaration.get(field) != value for field, value in expected.items()):
        raise ValueError("B5 ctl requires the B2 incremental table declaration")

    model_bytes = CONFIG_FILE.read_bytes()
    if sha256(model_bytes).hexdigest() != CONFIG_SHA256:
        raise ValueError("B5 synthetic mart configuration hash changed")
    customer = _customer_binding(postgres.root) if linked else None
    runtime = make_refresh(postgres, model_bytes, source_file, daily=False, customer=customer)
    if type(runtime) is not PostgresDataRefresh:
        raise ValueError("B5 ctl requires the PostgreSQL batch runtime")
    scope = approval_scope(source_bytes, postgres_policy_sha256(runtime.retail, customer))
    revision = f"{REVISION}:convergence:{_digest(scope)}"
    if _digest([MART, CONFIG_SHA256, runtime.config, revision]) != runtime.input_version:
        raise ValueError("B5 ctl source configuration changed while binding")
    store = CtlStore(runtime.store, postgres.owner["system_identifier"],
                     scope["source_config_sha256"], runtime.input_version)
    return CtlRefresh(store=store, capture=runtime.capture, config=runtime.config,
                      config_sha256=CONFIG_SHA256, revision=revision, approval=runtime.approval,
                      postgres=postgres, retail=runtime.retail, work=runtime.work, customer=customer,
                      retail_catalog=retail_catalog)
