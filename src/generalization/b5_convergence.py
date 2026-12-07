"""Source-dispatched worker bindings for the private B5 convergence fixture."""

from contextlib import ExitStack, contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import stat
import subprocess
from tempfile import NamedTemporaryFile, TemporaryDirectory

from psycopg import sql

from . import b2_capture, b2_demo
from .b5_batch_backend import BatchRefresh, MART, _digest
from .b5_batch_capture import IcebergEventCapture
from .b5_batch_runtime import CONFIG_SHA256, DATABASE, READER, REVISION, SOCKET_PORT, WRITER, _local_entry
from .b5_batch_store import PostgresStore
from .b5_data_model import stage_silver
from .b5_file_capture import FileEventCapture
from .cli import _load
from .contracts import load_contract
from .source_v2.validator import validate


DBT_ROLE = "b5_dbt_candidate"
DBT_SCHEMA = "t2_b5_data_convergence"
PROJECT_ROOT = Path(__file__).resolve().parents[2]
DBT_PROJECT = PROJECT_ROOT / "dbt/b5_data_path"
BUILD_SQL_FORMAT = "b5/dbt-build-sql/1"
_MODEL_PATH = Path("b5_data_path/models") / f"{MART}.sql"
DATA_HEAD_DDL = """
CREATE TABLE b5_fixture.data_head (
    singleton integer PRIMARY KEY CHECK (singleton = 1),
    silver_run_id text REFERENCES silver.b5_data_path_runs
);
INSERT INTO b5_fixture.data_head VALUES (1, NULL);
"""


def _read_private(path):
    _local_entry(path.lstat(), stat.S_ISREG, 0o600)
    return path.read_bytes()


def _directory(root, name):
    path = root / name
    _local_entry(path.lstat(), stat.S_ISDIR, 0o700)
    return path


def dbt_project_sha256():
    files = ("dbt_project.yml", "macros/b5_candidate_table.sql",
             "models/daily_event_totals.sql", "models/sources.yml")
    return _digest([(name, sha256((DBT_PROJECT / name).read_bytes()).hexdigest()) for name in files])


def _compiled_dbt_sql(target):
    report = json.loads((target / "run_results.json").read_bytes())
    results = report["results"]
    if len(results) != 1:
        raise ValueError("B5 dbt invocation must contain one model result")
    result = results[0]
    if (result.get("unique_id") != f"model.b5_data_path.{MART}" or result.get("status") != "success"
            or result.get("compiled") is not True or not isinstance(result.get("compiled_code"), str)):
        raise ValueError("B5 dbt invocation lacks a successful compiled model result")
    query = (target / "compiled" / _MODEL_PATH).read_bytes()
    if not query.strip() or query != result["compiled_code"].encode("utf-8"):
        raise ValueError("B5 compiled query differs from the successful dbt result")
    return query, report["metadata"]


def _capture_dbt_sql(run_target, compile_target, run_id, candidate_oid, project_sha256):
    query, run = _compiled_dbt_sql(run_target)
    recompiled, compile_result = _compiled_dbt_sql(compile_target)
    if query not in (run_target / "run" / _MODEL_PATH).read_bytes():
        raise ValueError("B5 compiled query is absent from the executed dbt statement")
    if (query != recompiled or compile_result["dbt_version"] != run["dbt_version"]
            or compile_result["invocation_id"] == run["invocation_id"]):
        raise ValueError("B5 independent dbt compilation differs from the successful run")
    return {"format": BUILD_SQL_FORMAT, "silver_run": run_id, "candidate_oid": candidate_oid,
            "dbt_project_sha256": project_sha256, "dbt_version": run["dbt_version"],
            "dbt_invocation_id": run["invocation_id"], "dbt_compile_invocation_id": compile_result["invocation_id"],
            "recompiled_sql_sha256": sha256(recompiled).hexdigest(),
            "sql": query.decode("utf-8"), "sql_sha256": sha256(query).hexdigest()}


def approval_scope(source_bytes, policy_sha256):
    return {"mart": MART, "model_config_sha256": CONFIG_SHA256,
            "source_config_sha256": sha256(source_bytes).hexdigest(), "policy_sha256": policy_sha256}


def _approval(root, expected):
    def check():
        approved = _read_private(root / "publication-approval.json")
        if json.loads(approved) != expected:
            raise ValueError("B5 fixture publication approval differs from the registered binding")
        return sha256(approved).hexdigest()

    return check


class PostgresDataRefresh(BatchRefresh):
    """Bind PostgreSQL Silver and dbt output to the existing B5 stage and publish transactions."""

    def __init__(self, *, postgres, retail, work, customer=None, retail_catalog=None, **options):
        super().__init__(**options)
        self.postgres = postgres
        self.retail = retail
        self.retail_catalog = retail_catalog
        self.customer = customer
        self.work = work

    def _execute(self, tx, stage, context, history):
        if stage == "refresh_silver":
            return self._stage_inputs(tx, context, history["commit_bronze"][1])
        if stage == "refresh_gold":
            silver = history["refresh_silver"][1]
            impact = history["compute_impact"][1]
            evidence = self._materialize(tx, silver["silver_run"])
            if evidence is not None:
                evidence = {**evidence, "dbt_days": silver["dbt_days"], "affected_days": impact["days"]}
            return self._read_candidate(tx, silver, impact, evidence)
        if stage in {"check_quality", "publish"}:
            silver = history["refresh_silver"][1]
            impact = history["compute_impact"][1]
            candidate = history["refresh_gold"][1]
            if stage == "publish":
                tx.connection.execute(sql.SQL("LOCK TABLE {} IN ACCESS SHARE MODE").format(
                    self._relation(silver["silver_run"])
                ))
            evidence = candidate.get("build_sql")
            observed = self._read_candidate(tx, silver, impact, evidence)
            if not observed["dbt_verified"] or observed != candidate:
                if stage == "publish":
                    raise ValueError("B5 dbt candidate differs from the passed quality receipt")
                return {"candidate_ref": history["refresh_gold"][0], "passed": False,
                        "reason": "dbt_candidate_mismatch"}
            result = super()._execute(tx, stage, context, history)
            if stage == "publish":
                if evidence is not None:
                    result["build_sql_sha256"] = _digest(evidence)
                tx.execute("UPDATE {table}data_head SET silver_run_id = ? WHERE singleton = 1",
                           (silver["silver_run"],))
            return result
        return super()._execute(tx, stage, context, history)

    def _stage_inputs(self, tx, context, bronze):
        run_id = _digest(context)[:40]
        previous, = tx.execute(
            "SELECT silver_run_id FROM {table}data_head WHERE singleton = 1"
        ).fetchone()
        app_uuid, app_snapshot = bronze["head"]
        retail_uuid, retail_snapshot = self.retail["head"]
        with ExitStack() as stack:
            catalog = stack.enter_context(b2_capture.catalog(self.capture.bronze_root))
            retail_catalog = catalog
            if self.retail_catalog is not None:
                retail_catalog = stack.enter_context(self.retail_catalog())
            app = catalog.load_table(b2_capture.LOG)
            retail = retail_catalog.load_table(b2_demo.ORDER_LOG)
            if (str(app.metadata.table_uuid), str(retail.metadata.table_uuid)) != (app_uuid, retail_uuid):
                raise ValueError("B5 Silver Bronze table identity changed")
            inputs = dict(
                run_id=run_id, previous_run_id=previous,
                app_table=app, app_snapshot_id=app_snapshot,
                retail_table=retail, retail_snapshot_id=retail_snapshot,
                retail_config_sha256=self.retail["config_sha256"],
            )
            if self.customer is None:
                days = stage_silver(tx.connection, **inputs, in_stage_transaction=True)
            else:
                from . import b4_retail_scd2
                from .b5_scd2_link import stage_silver_with_customer_link

                self.approval()
                days = stage_silver_with_customer_link(
                    tx.connection, **inputs, customer_table=catalog.load_table(b4_retail_scd2.TABLE),
                    customer_head=self.customer["head"],
                    customer_config_sha256=self.customer["config_sha256"],
                )
        observed = tx.connection.execute("""
            SELECT event_id, event_ts_utc, amount_minor
            FROM silver.events_common WHERE run_id = %s AND source_id = 'rees46' ORDER BY event_id
        """, (run_id,)).fetchall()
        events = [[key, timestamp.isoformat(timespec="seconds").replace("+00:00", "Z"), amount]
                  for key, timestamp, amount in observed]
        projected = self._silver(bronze)
        if events != projected["events"]:
            raise ValueError("B5 PostgreSQL Silver differs from the committed app Bronze")
        result = {**projected, "silver_run": run_id, "retail_bronze": self.retail["head"],
                  "dbt_days": [day.isoformat() for day in days]}
        if self.customer is not None:
            result["customer_bronze"] = self.customer["head"]
        return result

    @staticmethod
    def _relation(run_id):
        return sql.Identifier(DBT_SCHEMA, "daily_" + run_id)

    def _candidate_identity(self, tx, run_id):
        return tx.connection.execute("""
            SELECT pg_get_userbyid(c.relowner), c.relkind, c.oid
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = %s AND c.relname = %s
        """, (DBT_SCHEMA, "daily_" + run_id)).fetchone()

    def _materialize(self, tx, run_id):
        if not re.fullmatch(r"[a-z0-9_]{1,40}", run_id):
            raise ValueError("invalid B5 Silver run ID")
        handoff = self.work / f"dbt-build-sql-{run_id}.json"
        identity = self._candidate_identity(tx, run_id)
        if identity is not None:
            # dbt commits separately. Only reuse a successful capture for this
            # exact relation when the refresh_gold transaction needs a retry.
            try:
                evidence = json.loads(_read_private(handoff))
            except FileNotFoundError:
                return None
            if (identity == (DBT_ROLE, "r", evidence["candidate_oid"])
                    and evidence["silver_run"] == run_id
                    and evidence["dbt_project_sha256"] == dbt_project_sha256()):
                return evidence
            return None
        project_sha256 = dbt_project_sha256()
        with self.postgres.connect(DBT_ROLE, verify_system=True), \
                self.postgres.socket_host() as host, TemporaryDirectory(dir=self.work) as dirname:
            root = Path(dirname)
            profile = {"b5_data_path": {"target": "private", "outputs": {"private": {
                "type": "postgres", "host": host, "port": SOCKET_PORT, "user": DBT_ROLE,
                "password": "", "dbname": DATABASE, "schema": DBT_SCHEMA, "threads": 1,
                "connect_timeout": 3,
            }}}}
            # JSON is valid YAML and keeps the generated profile free of shell substitution.
            (root / "profiles.yml").write_text(json.dumps(profile))
            runner = [os.environ["ELP_B5_DBT_PYTHON"], "-B", "-c",
                      "import sys; from dbt.cli.main import dbtRunner; "
                      "sys.exit(0 if dbtRunner().invoke(sys.argv[1:]).success else 1)"]
            options = ["--project-dir", str(DBT_PROJECT), "--profiles-dir", str(root), "--select", MART,
                       "--vars", json.dumps({"b5_silver_run": run_id, "b5_convergence": True})]
            for command in ("compile", "run"):
                subprocess.run(
                    [*runner, "--no-use-colors", "--no-partial-parse", "--write-json",
                     "--log-path", str(root / "logs"), command, "--target-path", str(root / command), *options],
                    check=True, timeout=60, cwd=root, pass_fds=(int(Path(host).name),),
                )
            identity = self._candidate_identity(tx, run_id)
            if identity is None or identity[:2] != (DBT_ROLE, "r") or dbt_project_sha256() != project_sha256:
                raise ValueError("B5 successful dbt run lacks its pinned candidate table")
            evidence = _capture_dbt_sql(root / "run", root / "compile", run_id, identity[2], project_sha256)
            # Publish the private handoff atomically while the Gold head lock
            # still serializes workers. Never promote artifacts from a failed run.
            with NamedTemporaryFile(dir=root, delete=False) as stream:
                stream.write(json.dumps(evidence).encode("utf-8"))
                stream.flush()
                os.fsync(stream.fileno())
            Path(stream.name).replace(handoff)
            return evidence

    def _read_candidate(self, tx, silver, impact, evidence):
        run_id = silver["silver_run"]
        identity = self._candidate_identity(tx, run_id)
        if identity is None or identity[:2] != (DBT_ROLE, "r"):
            raise ValueError("B5 dbt candidate must be a table owned by the candidate role")
        rows = tx.connection.execute(sql.SQL("""
            SELECT event_day::text, event_count, amount_minor_sum, config_sha256, refresh_run_id
            FROM {} ORDER BY event_day
        """).format(self._relation(run_id))).fetchall()
        candidate = self._candidate(silver, {**impact, "days": silver["dbt_days"]})
        expected = [(*row, self.config_sha256, run_id) for row in candidate["rows"]]
        days = set(impact["days"])
        # Daily reconciliation can advance the shared Gold head independently of
        # the previous dbt Silver run. Verify all dbt rows before trimming scope.
        verified = (candidate["status"] == "ready_offline" and rows == expected
                    and days <= set(silver["dbt_days"]))
        result = {**impact, "bronze": silver["bronze"], "status": candidate["status"],
                "reason": candidate["reason"], "dbt_verified": verified, "silver_run": run_id,
                "retail_bronze": silver["retail_bronze"], "dbt_content_sha256": _digest(rows),
                "rows": [list(row[:3]) for row in rows if row[0] in days]}
        if evidence is not None and evidence["candidate_oid"] == identity[2]:
            result["build_sql"] = evidence
        return result


def postgres_policy_sha256(retail, customer=None):
    policy = [dbt_project_sha256(), retail]
    if customer is not None:
        policy.extend(["d22-same-source-v1", customer])
    return _digest(policy)


def make_refresh(postgres, config_bytes, source_file, *, daily, customer=None):
    root = postgres.root
    source_bytes = _read_private(source_file)
    source_config = _load(source_bytes)
    if validate(source_config):
        raise ValueError("invalid B5 convergence source configuration")
    kind = source_config["connection"]["kind"]
    if customer is None and os.path.lexists(root / "customer.json"):
        raise ValueError("D-22 customer binding requires the linked ctl worker")
    if customer is not None and (kind != "postgres" or daily):
        raise ValueError("D-22 requires the PostgreSQL batch_refresh binding")
    work = _directory(root, "work")
    options = {"config": json.loads(config_bytes), "config_sha256": CONFIG_SHA256}
    writer = lambda: postgres.connect(WRITER, verify_system=True)

    if kind == "file" and not daily:
        if source_config["source_id"] != "rees46":
            raise ValueError("B5 convergence file projection requires the REES46 fixture")
        capture = FileEventCapture(
            source_bytes, reader_contract=load_contract(PROJECT_ROOT / "sources/rees46.yaml"),
            input_root=_directory(root, "input"), bronze_root=_directory(root, "file-bronze"),
            work_root=work, data_origin="replay", amount_minor=lambda event: 7,
            project_revision="convergence-rees46-constant-7-v1", max_zip_csv_bytes=20_000,
        )
        policy = capture.policy_sha256
        scope = approval_scope(source_bytes, policy)
        return BatchRefresh(
            **options, capture=capture, store=PostgresStore(writer, fixture_schema="b5_file_fixture"),
            revision=f"{REVISION}:convergence:{_digest(scope)}", approval=_approval(root, scope),
        )
    if kind != "postgres" or source_config["source_id"] != "rees46":
        raise ValueError("B5 convergence requires the registered REES46 PostgreSQL source")

    @contextmanager
    def source():
        with postgres.connect(READER, verify_system=True) as conn:
            yield conn

    retail = json.loads(_read_private(root / "retail.json"))
    policy = postgres_policy_sha256(retail, customer)
    scope = approval_scope(source_bytes, policy)
    options.update(capture=IcebergEventCapture(source, _directory(root, "bronze"), work),
                   store=PostgresStore(writer), revision=f"{REVISION}:convergence:{_digest(scope)}",
                   approval=_approval(root, scope))
    if daily:
        return BatchRefresh(**options)
    return PostgresDataRefresh(**options, postgres=postgres, retail=retail, work=work, customer=customer)
