"""bronze·잠금·PG·dbt 외부 경계를 대역으로 실행하는 날짜 연결 시험."""

from contextlib import contextmanager, nullcontext
from datetime import date
import json
from types import SimpleNamespace
from unittest.mock import Mock

import psycopg
from psycopg.pq import PipelineStatus, TransactionStatus
import pytest

from ingest import pg_incremental_publish as publisher, registered_candidate as adapter
from ingest import silver, stage2_day_lake as lake, stage3_day_run as day_run
from ingest.pg_publish import _INSERT_ORDER
from ingest.publish_scope import _KEY_HELPERS
from lake_io import DatasetPolicy, LocalBackend, lock_key
from test_stage2_silver import bronze_row


DAY = date(2019, 10, 2)
END = date(2019, 10, 31)


@pytest.fixture
def boundaries(tmp_path, monkeypatch):
    state = SimpleNamespace(
        schemas={}, relations={}, copied={}, published=[], dbt_calls=[], next_oid=100,
        valid_registry=True, fail_gate=False, hold_commit=False, alter_after_gate=False,
    )
    settings = dict(host="127.0.0.1", dbname="fixture", user="fixture", password="fixture-secret-value",
                    port="55432", sslmode="prefer", connect_timeout=5)
    live = dict(zip(("ops", "core", "marts"), (10, 11, 12), strict=True))
    live_relations = dict(zip(_INSERT_ORDER, range(20, 20 + len(_INSERT_ORDER)), strict=True))
    state.settings = settings

    def relation(schema, table, kind="r"):
        state.next_oid += 1
        state.relations[state.schemas[schema]][table] = (kind, state.next_oid, "fixture", "p")

    def create(schema):
        assert schema not in state.schemas
        state.next_oid += 1
        state.schemas[schema] = state.next_oid
        state.relations[state.next_oid] = {}

    class Cursor:
        def __enter__(self):
            return self

        def __exit__(self, *errors):
            pass

        def execute(self, query, params=None, **kwargs):
            query = query.as_string() if not isinstance(query, str) else query
            self.row = None
            self.statusmessage = None
            connection = self.connection
            if connection.info.transaction_status == TransactionStatus.IDLE:
                connection.info.transaction_status = TransactionStatus.INTRANS
            if query == "COMMIT":
                if state.hold_commit and state.publishing:
                    raise OSError("commit 확인 불가")
                self.statusmessage = "COMMIT"
                connection.info.transaction_status = TransactionStatus.IDLE
            elif query.startswith("SELECT current_user"):
                self.row = ("fixture", "fixture")
            elif query.startswith("CREATE SCHEMA "):
                create(query.split('"')[1])
            elif query.startswith("SELECT oid FROM pg_catalog.pg_namespace"):
                self.row = (state.schemas[params[0]],)
            elif query.startswith("CREATE TABLE "):
                _, schema, _, name, _ = query.split('"', 4)
                relation(schema, name)
            elif query.startswith("DROP SCHEMA"):
                schema = query.split('"')[1]
                assert not state.relations.pop(state.schemas.pop(schema))
            elif query.startswith(("DROP TABLE", "DROP VIEW")):
                _, schema, _, name, _ = query.split('"')
                relations = state.relations[state.schemas[schema]]
                del relations[name]
                if name == "replace_keys":
                    del relations["replace_keys_pkey"]
                if name in _KEY_HELPERS:
                    index, _ = _KEY_HELPERS[name]
                    del relations[index]
            elif "pg_catalog.pg_index" in query:
                self.row = (True,)

        @contextmanager
        def copy(self, query):
            _, schema, _, table, _ = query.as_string().split('"', 4)
            assert table == "current_d"
            state.copied[schema] = []
            yield SimpleNamespace(write_row=state.copied[schema].append)

        def fetchone(self):
            return self.row

    class Connection:
        autocommit = False
        closed = False

        def __init__(self):
            self.info = SimpleNamespace(user="fixture", transaction_status=TransactionStatus.IDLE,
                                        pipeline_status=PipelineStatus.OFF)

        def cursor(self, **kwargs):
            cursor = Cursor()
            cursor.connection = self
            return cursor

        @contextmanager
        def transaction(self):
            self.info.transaction_status = TransactionStatus.INTRANS
            try:
                yield
            finally:
                self.info.transaction_status = TransactionStatus.IDLE

        def rollback(self):
            self.info.transaction_status = TransactionStatus.IDLE

        def close(self):
            self.closed = True

    state.publishing = False

    def connect(**kwargs):
        if kwargs.get("autocommit"):
            return nullcontext("잠금 연결")
        return Connection()

    class Lock:
        def __init__(self, connection, dataset, partition):
            assert connection == "잠금 연결"
            self.key = lock_key(dataset, partition)
            self.held = False

        def __enter__(self):
            self.held = True
            return self

        def __exit__(self, *errors):
            self.held = False

        def assert_held(self):
            assert self.held

    def read_bronze(backend, *, reader_id, source_file_id, expected_run_id, day):
        assert day == DAY and source_file_id == day_run.SOURCE_FILE_ID
        assert expected_run_id == day_run.BRONZE_RUN and reader_id
        row = bronze_row(event_date=DAY, event_time="2019-10-02 01:02:03 UTC",
                         source_file_id=source_file_id)
        return silver.BronzeDay(expected_run_id, "fixture-bronze", source_file_id, day, 2,
                                [row, row.copy()])

    def registered_objects(cursor, schemas, owner):
        assert schemas == {name: name for name in live} and owner == "fixture"
        if not state.valid_registry:
            raise ValueError("registry 없음")
        return live, {}

    def registered_layout(cursor, schemas, oids, relations):
        return dict(schemas=schemas, schema_oids=oids, relations=live_relations,
                    registry_birth_runs=dict.fromkeys(live, "initial"))

    def oid_map(cursor, schema_oid, owner, tables, kind="r", *, exact=True):
        assert owner == "fixture"
        if schema_oid in live.values():
            return {name: live_relations[name] for name in tables}
        observed = {name: oid for name, (seen_kind, oid, _, _) in state.relations[schema_oid].items()
                    if seen_kind == kind}
        assert set(observed) == set(tables)
        return observed

    def identities(cursor, oids, owner, previous):
        assert owner == "fixture"
        assert all(state.schemas[name] == oid for name, oid in oids.items())

    def candidate_relations(cursor, schema_oid, owner):
        return oid_map(cursor, schema_oid, owner, (*_INSERT_ORDER, "replace_keys"))

    def prepare(cursor, scope, source_schema, source_table, layout):
        assert source_table == "current_d" and state.copied[source_schema]
        assert (scope.processed_date, scope.range_end_date) == (DAY, END)
        for table in adapter._work_names(scope).values():
            relation(scope.work_schema, table)
        relation(scope.work_schema, "replace_keys_pkey", "i")
        for index, _ in _KEY_HELPERS.values():
            relation(scope.work_schema, index, "i")

    def compose(cursor, scope, old_relations, candidate, composite):
        for table in _INSERT_ORDER:
            relation(candidate, table)
            relation(composite, table, "v")
        relation(candidate, "replace_keys")
        relation(candidate, "replace_keys_pkey", "i")

    def dbt_capture(argv, profiles_dir, env, captured, evidence):
        command = argv[4]
        variables = json.loads(argv[argv.index("--vars") + 1])
        schema = env["DBT_STAGE2_FIXTURE_SCHEMA"]
        assert variables["stage2_source_table"] == "publish_context"
        assert variables["stage2_processed_date"] == DAY.isoformat()
        assert variables["stage2_range_end_date"] == END.isoformat()
        state.dbt_calls.append((command, variables["stage2_run_id"], DAY, END))
        if command == "run":
            assert schema == variables["stage2_source_schema"]
            for table in _INSERT_ORDER:
                relation(schema, table)
            nodes = [
                {"info": {"name": "LogModelResult"}, "data": {"node_info": {
                    "unique_id": f"model.stage2_v1.{table}", "node_status": "success",
                }}} for table in _INSERT_ORDER
            ]
        else:
            assert all(row[0] == "v" for row in state.relations[state.schemas[schema]].values())
            nodes = [
                {"info": {"name": "LogTestResult"}, "data": {
                    "node_info": {"unique_id": f"test.stage2_v1.test_{index}"},
                    "status": "fail" if state.fail_gate and index == 0 else "pass",
                }} for index in range(85)
            ]
        failed = command == "test" and state.fail_gate
        count = len(nodes)
        nodes.append({"info": {"name": "StatsLine", "msg": (
            f"Done. PASS={count - failed} WARN=0 ERROR={int(failed)} "
            f"SKIP=0 NO-OP=0 TOTAL={count}"
        )}})
        captured["stdout"].extend("\n".join(map(json.dumps, nodes)).encode() + b"\n")
        captured["stderr"].extend(env["DBT_ENV_SECRET_STAGE2_PASSWORD"].encode() + b"\n")
        evidence["child_reaped"] = True
        return int(failed)

    def previous(connection, cursor, name, registry, owner, run_id, evidence):
        if state.alter_after_gate:
            source, = state.copied
            relation(source, "unrecorded")
        create(name)
        evidence["previous_schema_oid"] = state.schemas[name]
        state.publishing = True
        state.published.append(run_id)

    def completed_month(root):
        assert root == tmp_path / "lake"
        return {"status": "already_complete", "run_id": day_run.BRONZE_RUN, "month": "2019-10"}

    state.load_settings = lambda: settings
    # 별도 worker CLI를 타는 성공 시험도 실제 OS와 Docker를 조회하지 않는다.
    monkeypatch.setattr(day_run, "check_execution_resources", Mock(return_value={}))
    monkeypatch.setattr(day_run, "_validate_lake_root", lambda path: path)
    monkeypatch.setattr(day_run, "check_completed_month", completed_month)
    monkeypatch.setattr(psycopg, "connect", connect)
    monkeypatch.setattr(day_run, "connect", connect)
    monkeypatch.setattr(day_run, "ClientCursor", lambda connection: connection.cursor())
    monkeypatch.setattr(adapter, "ClientCursor", lambda connection, **kwargs: connection.cursor())
    monkeypatch.setattr(lake, "PartitionLock", Lock)
    monkeypatch.setattr(silver, "read_bronze_day", read_bronze)
    for module, attribute, replacement in (
        (day_run, "_schema_identities", identities),
        (adapter, "_schema_identities", identities),
        (publisher, "_schema_identities", identities),
        (adapter, "_object_oids", oid_map),
        (adapter, "_candidate_relations", candidate_relations),
        (publisher, "_candidate_relations", candidate_relations),
        (publisher, "_registered_objects", registered_objects),
        (publisher, "_registered_layout", registered_layout),
        (publisher, "_lock_relations", lambda *a: None),
        (publisher, "_record_previous", previous),
        (publisher, "_columns", lambda *a: ({}, {})),
        (publisher, "_check_foreign_keys", lambda *a: None),
        (publisher, "_validate_rows", lambda *a: {}),
        (publisher, "_replace_rows", lambda *a: None),
        (day_run, "_relations", lambda cursor, oid: dict(state.relations[oid])),
        (adapter, "_relations", lambda cursor, oid: dict(state.relations[oid])),
        (day_run, "_table_count", lambda *a, **k: 1),
        (day_run, "_capture_dbt", dbt_capture),
        (adapter, "_prepare_scope_tables", prepare),
        (adapter, "_cut_and_compose", compose),
    ):
        monkeypatch.setattr(module, attribute, replacement)
    return state


def call(tmp_path, run_id, boundaries, **kwargs):
    return day_run.run_day(lake_root=tmp_path / "lake", output_dir=tmp_path / run_id,
                           run_id=run_id, processed_date=DAY, range_end_date=END,
                           settings_provider=boundaries.load_settings, **kwargs)


def test_gate_failure_and_identical_input_recompute(tmp_path, boundaries):
    state = boundaries
    state.fail_gate = True
    failed = call(tmp_path, "day-fail", boundaries)
    assert failed["status"] == "unpublished"
    assert failed["cleanup"]["status"] == "removed"
    assert state.published == [] and not state.schemas
    state.fail_gate = False
    first = call(tmp_path, "day-first", boundaries, equivalence_prior_run="day-fail")
    state.publishing = False
    second = call(tmp_path, "day-again", boundaries, equivalence_prior_run="day-first")
    assert first["status"] == second["status"] == "published"
    assert first["monthly_split"]["status"] == second["monthly_split"]["status"] == "already_complete"
    assert first["cleanup"]["status"] == second["cleanup"]["status"] == "removed"
    assert first["silver"]["receipt"]["counts"] == second["silver"]["receipt"]["counts"] == {
        "input": 2, "silver": 1, "quarantine": 0, "retransmission": 1,
    }
    for receipt, prior in ((first, "day-fail"), (second, "day-first")):
        gate = receipt["silver"]["receipt"]["equivalence"]
        assert gate["prior_run"] == prior
        assert gate["status"] == "passed"
    backend = LocalBackend(tmp_path / "lake", policy=DatasetPolicy("real"))
    for dataset in ("silver_events", "quarantine_silver"):
        assert set(backend.list_versions(dataset, f"event_date={DAY}")) == {
            "day-fail", "day-first", "day-again",
        }
    assert state.published == ["day-first", "day-again"]
    first_rows, second_rows = list(state.copied.values())[-2:]
    assert first_rows == second_rows and len(first_rows) == 1
    assert set(state.schemas) == {"prev_day-first", "prev_day-again"}
    assert state.dbt_calls == [
        (command, run_id, DAY, END)
        for run_id in ("day-fail", "day-first", "day-again") for command in ("run", "test")
    ]
    assert json.loads((tmp_path / "day-again" / "receipt.json").read_text()) == second
    for command in ("run", "test"):
        log = (tmp_path / "day-again" / second["dbt"][command]["log"]).read_text()
        assert state.settings["password"] not in log and "[REDACTED]" in log


def test_unknown_publish_preserves_scratch_and_previous(tmp_path, boundaries):
    boundaries.hold_commit = True
    receipt = call(tmp_path, "day-hold", boundaries)
    assert receipt["status"] == "hold" and receipt["cleanup"]["status"] == "preserved"
    assert receipt["publication"]["previous_identity_confirmed"] is False
    assert set(boundaries.schemas) == {
        "prev_day-hold", *(row["name"] for row in receipt["temporary_schemas"]),
    }


def test_unregistered_targets_block_candidate_build(tmp_path, boundaries):
    boundaries.valid_registry = False
    receipt = call(tmp_path, "day-unregistered", boundaries)
    assert receipt["status"] == "unpublished"
    assert not boundaries.schemas and not boundaries.dbt_calls and not boundaries.published


def test_missing_range_requires_explicit_input_before_settings(tmp_path):
    receipt = day_run.run_day(
        lake_root=tmp_path / "lake", output_dir=tmp_path / "output", run_id="missing-end",
        processed_date=DAY,
        settings_provider=lambda: pytest.fail("범위 검증 전에 설정을 읽었습니다."),
    )
    assert receipt["status"] == "unpublished"
    assert receipt["input_error"] == "range_end_date_required"
    assert not (tmp_path / "output").exists()


def test_cleanup_holds_when_relation_inventory_changes(tmp_path, boundaries):
    boundaries.alter_after_gate = True
    receipt = call(tmp_path, "cleanup-mismatch", boundaries)
    assert receipt["status"] == "hold" and receipt["cleanup"]["status"] == "preserved"
    assert receipt["publication"]["status"] == "published"
    assert set(boundaries.schemas) == {
        "prev_cleanup-mismatch", *(row["name"] for row in receipt["temporary_schemas"]),
    }


@pytest.mark.parametrize(("day", "end", "input_error"), [
    (date(2019, 10, 1), END, "processed_date_before_stage3"),
    (DAY, DAY, "range_end_date_outside_stage3"),
    (date(2019, 11, 1), END, "processed_date_after_range_end"),
])
def test_unapproved_boundary_stops_before_settings(tmp_path, day, end, input_error):
    receipt = day_run.run_day(
        lake_root=tmp_path / "lake", output_dir=tmp_path / "output", run_id="unapproved-end",
        processed_date=day, range_end_date=end,
        settings_provider=lambda: pytest.fail("범위 검증 전에 설정을 읽었습니다."),
    )
    assert receipt["status"] == "unpublished"
    assert receipt["input_error"] == input_error
    assert not (tmp_path / "output").exists()


def test_month_check_failure_precedes_settings_silver_and_pg(tmp_path, monkeypatch):
    root = tmp_path / "lake"
    calls = []

    def fail_month(lake_root):
        assert lake_root == root
        calls.append(lake_root)
        raise RuntimeError("합성 월 완료 확인 실패")

    def unexpected(*args, **kwargs):
        calls.append("후속 단계")

    monkeypatch.setattr(day_run, "_validate_lake_root", lambda path: path)
    monkeypatch.setattr(day_run, "check_completed_month", fail_month)
    monkeypatch.setattr(day_run, "_publish_silver", unexpected)
    monkeypatch.setattr(day_run, "connect", unexpected)

    receipt = day_run.run_day(
        lake_root=root, output_dir=tmp_path / "output", run_id="month-precheck-fail",
        processed_date=DAY, range_end_date=END, settings_provider=unexpected,
    )

    assert calls == [root]
    assert receipt["status"] == "unpublished"
    assert receipt["silver"]["status"] == "not_started"



def test_cli_resource_hold_stops_before_run_day_and_settings(tmp_path, monkeypatch, capsys):
    from ingest.stage3_resource_guard import ResourceHold

    guard = Mock(side_effect=ResourceHold("대역 조회 오류 원문"))
    run_day = Mock()
    settings = Mock()
    monkeypatch.setattr(day_run, "check_execution_resources", guard)
    monkeypatch.setattr(day_run, "run_day", run_day)
    monkeypatch.setattr(day_run, "_settings", settings)

    assert day_run.main([
        "--lake-root", str(tmp_path / "lake"),
        "--output-dir", str(tmp_path / "output"),
        "--run-id", "resource-hold",
        "--processed-date", DAY.isoformat(),
        "--range-end-date", END.isoformat(),
    ]) == 1

    guard.assert_called_once_with()
    run_day.assert_not_called()
    settings.assert_not_called()
    assert capsys.readouterr() == ("hold\n", "")


def test_cli_forwards_equivalence_prior_run(tmp_path, monkeypatch):
    runner = Mock(return_value={"status": "published"})
    monkeypatch.setattr(day_run, "check_execution_resources", Mock())
    monkeypatch.setattr(day_run, "run_day", runner)

    assert day_run.main([
        "--lake-root", str(tmp_path / "lake"),
        "--output-dir", str(tmp_path / "output"),
        "--run-id", "fixture-new",
        "--processed-date", DAY.isoformat(),
        "--range-end-date", END.isoformat(),
        "--equivalence-prior-run", "fixture-prior",
    ]) == 0

    runner.assert_called_once_with(
        lake_root=tmp_path / "lake", output_dir=tmp_path / "output", run_id="fixture-new",
        processed_date=DAY, range_end_date=END, equivalence_prior_run="fixture-prior",
    )
