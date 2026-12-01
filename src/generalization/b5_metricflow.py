"""Discover one approved metric from an admitted B5 Gold publication."""
import csv
from datetime import date, datetime
from decimal import Decimal
import json
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory

import psycopg

from .b5_batch_backend import MART, STAGES, _digest
from .b5_batch_ctl import LINKED_RUNTIME, make_linked_runtime
from .b5_batch_daily_close import DAG_ID as DAILY_DAG, _close_day
from .b5_batch_runtime import DATABASE, SOCKET_PORT, WRITER, make_runtime
from .b5_batch_store import StageTransaction


SCHEMA = "b5_file_fixture"
ROLE = "b5_metricflow_reader"
LINKED_SCHEMA = "b5_fixture"
LINKED_ROLE = "b5_linked_metricflow_reader"
PROJECT = "b5_published_gold"
METRIC = "b5_daily_event_count"
MODEL = "published_daily_events"
SEMANTIC_MODEL = "b5_daily_event_totals"
DAG = "batch_refresh"

# Install only in the owned fixture. MetricFlow cannot read B5 stage or candidate tables.
CATALOG_DDL = """
CREATE ROLE b5_metricflow_reader LOGIN;
ALTER ROLE b5_metricflow_reader SET default_transaction_read_only = on;
ALTER ROLE b5_metricflow_reader SET statement_timeout = '10s';
ALTER ROLE b5_metricflow_reader SET timezone = 'UTC';
GRANT CONNECT ON DATABASE elp_b5_runtime TO b5_metricflow_reader;
GRANT EXECUTE ON FUNCTION pg_control_system() TO b5_metricflow_reader;
CREATE VIEW b5_file_fixture.metricflow_days AS
SELECT day::date AS date_day
FROM (SELECT min(event_day) lo, max(event_day) hi FROM b5_file_fixture.gold) bounds
CROSS JOIN LATERAL generate_series(lo::timestamp, hi::timestamp, interval '1 day') AS days(day);
GRANT USAGE ON SCHEMA b5_file_fixture TO b5_metricflow_reader;
GRANT SELECT ON b5_file_fixture.gold, b5_file_fixture.metricflow_days TO b5_metricflow_reader;
"""


LINKED_CATALOG_DDL = CATALOG_DDL.replace(SCHEMA, LINKED_SCHEMA).replace(ROLE, LINKED_ROLE)


def _daily_publication(tx, context, records, published):
    day = _close_day(datetime.fromisoformat(context["start"]), datetime.fromisoformat(context["end"]))
    comparison = tx.execute("""
        SELECT d.mismatch, d.ref, d.detail, o.detail
        FROM {table}daily_comparison d
        JOIN {table}alert_outbox o USING (utc_day)
        WHERE d.utc_day = ?
    """, (day,)).fetchone()
    if comparison is None:
        return False
    mismatch, ref, detail, outbox = comparison
    if mismatch is not True or _digest(detail) != ref or outbox != {"ref": ref, **detail}:
        return False

    bronze = records["commit_bronze"]
    impact = records["compute_impact"]
    candidate = records["refresh_gold"]
    capture_id = _digest([DAILY_DAG, MART, day, context["input_version"]])
    recovered = sorted(row["event_id"] for row in bronze["rows"] if row["capture_run_id"] == capture_id)
    base = {
        "version": detail["base_version"], "gold": detail["incremental"],
        "applied": sorted(set(published["applied"]) - set(impact["pending"])),
    }
    return (
        detail == {
            "utc_day": day, "run_id": context["run_id"], "input_version": context["input_version"],
            "bronze": bronze["head"], "source_key_count": len(published["applied"]),
            "missing_keys": recovered, "unapplied_keys": impact["pending"],
            "base_version": base["version"], "published_version": published["version"],
            "incremental": base["gold"], "full": published["gold"], "mismatch": True,
        }
        and bool(recovered or impact["pending"] or base["gold"] != published["gold"])
        and impact["base"] == _digest(base)
        and candidate == {**impact, "bronze": bronze["head"], "status": "ready_offline",
                          "reason": None, "rows": published["gold"]}
    )


def _publication(tx, schema):
    try:
        runtime = make_linked_runtime() if schema == LINKED_SCHEMA else make_runtime()
        if runtime.store.fixture_schema != schema or runtime.approval is None:
            return None
        approved = runtime.approval()
        receipt = tx.execute("""
            SELECT h.version, s.dag_id, s.run_id, s.body
            FROM {table}refresh_head h
            JOIN {table}refresh_stage g ON g.ref = h.version
                AND g.dag_id IN (?, ?) AND g.stage = 'refresh_gold'
            JOIN {table}refresh_stage s ON s.dag_id = g.dag_id
                AND s.run_id = g.run_id AND s.stage = 'publish'
            WHERE h.singleton = 1
        """, (DAG, DAILY_DAG if schema == LINKED_SCHEMA else DAG)).fetchone()
        if receipt is None:
            return None

        version, dag_id, run_id, body = receipt
        context = json.loads(body)["context"]
        if (context["dag_id"], context["run_id"], context["input_version"]) != (
            dag_id, run_id, runtime.input_version,
        ):
            return None
        refs, records = {}, {}
        parent = None
        for stage in STAGES:
            stored = runtime._load(tx, context, stage, parent)
            if stored is None:
                return None
            parent, record = stored
            refs[stage], records[stage] = parent, record["payload"]
        quality = records["check_quality"]
        if (refs["refresh_gold"] != version or quality.get("passed") is not True
                or quality.get("candidate_ref") != version
                or records["publish"] != {"version": version, "approval_sha256": approved}):
            return None
        published = tx.published()
        silver = records["refresh_silver"]
        full = runtime._candidate(silver, {"days": sorted({row[1][:10] for row in silver["events"]})})
        if (full["status"] != "ready_offline" or full["rows"] != published["gold"]
                or sorted(row[0] for row in silver["events"]) != published["applied"]):
            return None
        if schema == LINKED_SCHEMA:
            linked = tx.execute("""
                SELECT r.silver_run, r.silver_ref, r.quality_ref, r.quality_passed, r.publish_ref,
                       d.silver_run_id, s.customer_snapshot, s.customer_config_sha256,
                       b.retail_snapshot, b.retail_config_sha256, c.bronze_ref,
                       r.generation, c.bronze_head, c.committed_at = r.published_at
                FROM ctl.mart_registry m
                JOIN ctl.refresh_run r
                  ON (m.binding_id, m.published_generation, m.published_version)
                   = (r.binding_id, r.generation, r.candidate_ref)
                JOIN ctl.capture_run c ON (c.binding_id, c.generation) = (r.binding_id, r.generation)
                JOIN silver.b5_scd2_link_runs s ON s.run_id = r.silver_run
                JOIN silver.b5_data_path_runs b ON b.run_id = r.silver_run
                CROSS JOIN b5_fixture.data_head d
                WHERE m.binding_id = ? AND m.mart_id = 'daily_event_totals'
                  AND m.published_version = ? AND d.singleton = 1
            """, (runtime.store.binding, version)).fetchone()
            if linked is None:
                return None
            *linked_receipts, generation, bronze_head, atomic = linked
            if tuple(linked_receipts) != (
                silver["silver_run"], refs["refresh_silver"], refs["check_quality"], True,
                refs["publish"], silver["silver_run"], runtime.customer["head"],
                runtime.customer["config_sha256"], runtime.retail["head"],
                runtime.retail["config_sha256"], refs["commit_bronze"],
            ) or silver.get("customer_bronze") != runtime.customer["head"]:
                return None
            # A later failed refresh can advance capture_position without replacing this publication.
            if dag_id == DAILY_DAG and (
                (generation, bronze_head, atomic) != (_digest(context), records["commit_bronze"]["head"], True)
                or not _daily_publication(tx, context, records, published)
            ):
                return None
        rows = [(day, count) for day, count, _ in published["gold"]]
        return (version, refs["publish"], run_id, rows) if rows else None
    except (FileNotFoundError, ValueError, KeyError, TypeError):
        return None


def _write_project(root, host, schema, role):
    # B0's dbt semantic model + additive daily measure with L6's post-publication registration.
    models = root / "models"
    models.mkdir()
    (root / "dbt_project.yml").write_text(json.dumps({
        "name": PROJECT, "version": "1.0.0", "config-version": 2, "profile": PROJECT,
        "model-paths": ["models"], "flags": {"send_anonymous_usage_stats": False},
    }))
    (root / "profiles.yml").write_text(json.dumps({PROJECT: {"target": "private", "outputs": {
        "private": {"type": "postgres", "host": host, "port": SOCKET_PORT, "user": role,
                    "password": "", "dbname": DATABASE, "schema": schema, "threads": 1,
                    "connect_timeout": 3},
    }}}))
    # These dbt nodes describe existing relations. Only dbt parse runs in this project.
    (models / f"{MODEL}.sql").write_text(
        "{{ config(alias='gold') }}\n"
        f"select event_day, event_count from {schema}.gold\n"
    )
    (models / "metricflow_days.sql").write_text(
        f"select date_day from {schema}.metricflow_days\n"
    )
    (models / "semantic.yml").write_text(json.dumps({
        "version": 2,
        "models": [{
            "name": "metricflow_days", "time_spine": {"standard_granularity_column": "date_day"},
            "columns": [{"name": "date_day", "granularity": "day"}],
        }],
        "semantic_models": [{
            "name": SEMANTIC_MODEL, "model": f"ref('{MODEL}')",
            "defaults": {"agg_time_dimension": "event_day"},
            "entities": [{"name": "activity_day", "type": "primary", "expr": "event_day"}],
            "dimensions": [{"name": "event_day", "type": "time",
                            "type_params": {"time_granularity": "day"}}],
            "measures": [{"name": METRIC, "agg": "sum", "expr": "event_count"}],
        }],
        "metrics": [{
            "name": METRIC, "label": "B5 daily event count",
            "description": "UTC daily event count from approved B5 Gold",
            "type": "simple", "type_params": {"measure": METRIC},
        }],
    }))


def _metricflow(endpoint, bin_dir, root, direct, schema, role):
    with endpoint.socket_host() as host:
        with psycopg.connect(host=host, port=SOCKET_PORT, dbname=DATABASE, user=role,
                             connect_timeout=3) as conn:
            identity = conn.execute("""
                SELECT current_database(), current_user, inet_server_addr(), inet_server_port(),
                    (pg_control_system()).system_identifier::text,
                    current_setting('transaction_read_only')
            """).fetchone()
            if identity != (DATABASE, role, None, None, endpoint.owner["system_identifier"], "on"):
                raise RuntimeError("MetricFlow requires the admitted read-only Unix fixture")
        _write_project(root, host, schema, role)
        env = {
            "PATH": f"{bin_dir}:/usr/bin:/bin", "HOME": str(root), "TMPDIR": str(root),
            "LC_ALL": "C.UTF-8", "TZ": "UTC", "PYTHONDONTWRITEBYTECODE": "1",
            "DBT_PROJECT_DIR": str(root), "DBT_PROFILES_DIR": str(root),
            "DBT_LOG_PATH": str(root / "logs"), "DBT_PARTIAL_PARSE": "false",
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false", "DO_NOT_TRACK": "1", "NO_COLOR": "1",
        }

        def run(tool, *args):
            result = subprocess.run(
                [bin_dir / tool, *args], cwd=root, env=env, stdin=subprocess.DEVNULL,
                capture_output=True, text=True, timeout=45, pass_fds=(int(Path(host).name),),
            )
            if result.returncode:
                raise RuntimeError(f"Local {tool} {args[0]} exited {result.returncode}")
            return result.stdout

        run("dbt", "parse")
        target = root / "target"
        manifest = json.loads((target / "manifest.json").read_text())
        semantic_manifest = json.loads((target / "semantic_manifest.json").read_text())
        node_id = f"model.{PROJECT}.{MODEL}"
        node = manifest["nodes"][node_id]
        semantic = manifest["semantic_models"][f"semantic_model.{PROJECT}.{SEMANTIC_MODEL}"]
        if ([metric["name"] for metric in semantic_manifest["metrics"]] != [METRIC]
                or semantic["depends_on"]["nodes"] != [node_id]
                or (node["database"], node["schema"], node["alias"]) != (DATABASE, schema, "gold")):
            raise RuntimeError("Unexpected MetricFlow manifest or Gold lineage")
        listed = re.findall(r"^• ([a-z0-9_]+):", run("mf", "list", "metrics"), re.MULTILINE)
        if listed != [METRIC]:
            raise RuntimeError("MetricFlow did not discover exactly the approved Gold metric")

        result_file = root / "query.csv"
        run("mf", "query", "--metrics", METRIC, "--group-by", "metric_time__day",
            "--start-time", direct[0][0], "--end-time", direct[-1][0], "--csv", str(result_file))
        with result_file.open(newline="") as stream:
            rows = sorted(
                (date.fromisoformat(row["metric_time__day"].split()[0]).isoformat(), Decimal(row[METRIC]))
                for row in csv.DictReader(stream)
            )
        if rows != direct:
            raise RuntimeError("MetricFlow query differs from the committed Gold aggregate")
        return listed


def discover(endpoint, bin_dir):
    """Return the live approved metric and its verified counts, or no exposed entry."""
    if Path(os.environ["ELP_B5_PRIVATE_ROOT"]) != endpoint.root:
        raise ValueError("MetricFlow and the B5 worker must share the same private root")
    linked = os.environ.get("ELP_BATCH_REFRESH_RUNTIME") == LINKED_RUNTIME
    schema, role = (LINKED_SCHEMA, LINKED_ROLE) if linked else (SCHEMA, ROLE)
    if not linked:
        try:
            if make_runtime().store.fixture_schema != schema:
                return None
        except (FileNotFoundError, ValueError):
            return None
    # Pin the head and rows through the independent MetricFlow connection.
    with endpoint.connect(WRITER, verify_system=True) as conn, conn.transaction():
        conn.execute("SET LOCAL lock_timeout = '5s'")
        conn.execute("SET LOCAL statement_timeout = '10s'")
        tx = StageTransaction(conn, postgres=True, fixture_schema=schema)
        tx.execute("SELECT version FROM {table}refresh_head WHERE singleton = 1 FOR SHARE")
        tx.execute("LOCK TABLE {table}gold, {table}applied IN SHARE MODE")
        publication = _publication(tx, schema)
        if publication is None:
            return None
        version, publish_ref, run_id, direct = publication
        with TemporaryDirectory(dir=endpoint.root / "work", prefix="metricflow-") as staging:
            metrics = _metricflow(endpoint, Path(bin_dir), Path(staging), direct, schema, role)
        if _publication(tx, schema) != publication:
            return None
        return {"metrics": metrics, "relation": f"{schema}.gold", "version": version,
                "publish_ref": publish_ref, "run_id": run_id, "rows": direct}
