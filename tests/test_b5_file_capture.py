"""Local, synthetic tests for the file/B5 capture boundary."""

from collections import defaultdict
from contextlib import closing, contextmanager
from datetime import UTC, datetime
import gzip
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import stat
from zipfile import ZipFile

import pytest

from generalization import b2_capture
from generalization.b5_batch_backend import BatchRefresh, MART, STAGES
from generalization.b5_batch_capture import IcebergEventCapture
from generalization.b5_batch_store import StageTransaction
from generalization.b5_file_capture import FileEventCapture
from generalization.contracts import load_contract
from test_demo_input_retail import row, workbook


SRC = Path(__file__).resolve().parents[1]
CONFIG_BYTES = (SRC / "src/generalization/b5_batch_runtime_config.json").read_bytes()
MODEL_HASH = sha256(CONFIG_BYTES).hexdigest()
HEADER = "event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session\n"
FIRST = [
    ("2025-01-01T23:59:00Z", "101", 11),
    ("2025-01-02T00:01:00Z", "102", -3),
]
SECOND = [("2025-01-01T23:58:00Z", "103", 7)]
AMOUNTS = {sku: amount for _, sku, amount in FIRST + SECOND}


def csv_body(events):
    return HEADER + "".join(
        f"{timestamp.replace('T', ' ').removesuffix('Z')} UTC,view,{sku},,,,,fixture,session\n"
        for timestamp, sku, _ in events
    )


def bronze(root):
    root.mkdir()
    with b2_capture.catalog(root) as catalog:
        catalog.create_namespace(b2_capture.NAMESPACE)
        catalog.create_table(b2_capture.LOG, b2_capture.LOG_SCHEMA)
    return root


def capture(root, table_root, names, *, source_id="rees46", project=None, revision="test-1"):
    config = {"contract_version": 2, "source_id": source_id,
              "connection": {"kind": "file"}, "files": names}
    if project is None:
        project = lambda event: AMOUNTS[event["product_id"]]
    return FileEventCapture(
        json.dumps(config).encode(), reader_contract=load_contract(SRC / "sources" / (source_id + ".yaml")),
        input_root=root, bronze_root=table_root, work_root=root, data_origin="replay",
        amount_minor=project, project_revision=revision, max_zip_csv_bytes=20_000,
    )


def extract(reader, run):
    return reader.extract(config_hash=MODEL_HASH, capture_id=run)


def commit(reader, proposal, run):
    return reader.commit(proposal, config_hash=MODEL_HASH, capture_id=run)


def expected_id(digest, number):
    return sha256(f"{digest}:{number}".encode()).hexdigest()


@pytest.mark.parametrize("source_id,name", [
    ("rees46", "events.csv"), ("rees46", "events.zip"),
    ("nasa_http", "access.log"), ("nasa_http", "access.gz"),
    ("online_retail_ii", "orders.xlsx"),
])
def test_existing_format_preserves_key_ordinal_origin(tmp_path, source_id, name):
    path = tmp_path / name
    if path.suffix == ".csv":
        path.write_text(csv_body(FIRST), encoding="utf-8")
    elif path.suffix == ".zip":
        with ZipFile(path, "w") as archive:
            archive.writestr("events.csv", csv_body(FIRST))
    elif source_id == "nasa_http":
        lines = ('example.invalid - - [01/Jul/1995:00:00:02 -0400] '
                 '"GET /synthetic HTTP/1.0" 200 12\n').encode()
        path.write_bytes(gzip.compress(lines) if path.suffix == ".gz" else lines)
    else:
        workbook(path, [[row()], [row(invoice="002")]])
    root = bronze(tmp_path / "bronze")
    digest = sha256(path.read_bytes()).hexdigest()
    reader = capture(tmp_path, root, [name], source_id=source_id, project=lambda _: -9)
    proposal = extract(reader, "first")
    result = commit(reader, proposal, "first")
    total = 1 if source_id == "nasa_http" else 2
    assert result["file_checkpoint"]["files"] == {name: {"sha256": digest, "records": total}}
    assert {event["event_id"] for event in result["rows"]} == {
        expected_id(digest, i) for i in range(1, total + 1)
    }
    assert {event["seq"] for event in result["rows"]} == set(range(1, total + 1))
    for event in result["rows"]:
        assert (event["source_id"], event["source_table"], event["data_origin"],
                event["capture_path"]) == (source_id, name, "replay", "file")
        assert json.loads(event["payload"])["amount_minor"] == -9
        assert json.loads(event["payload"])["source_file_id"] == digest
    assert not list(tmp_path.glob("b5-file-*"))


def test_incremental_checkpoint_retry_and_stale_extract(tmp_path):
    first, second = [tmp_path / name for name in ("first.csv", "second.csv")]
    first.write_text(csv_body(FIRST), encoding="utf-8")
    second.write_text(csv_body(SECOND), encoding="utf-8")
    root = bronze(tmp_path / "bronze")
    initial = capture(tmp_path, root, [first.name])
    first_result = commit(initial, extract(initial, "first"), "first")
    calls = []

    def project(event):
        calls.append(event["product_id"])
        return AMOUNTS[event["product_id"]]

    extended = capture(tmp_path, root, [first.name, second.name], project=project)
    proposal = extract(extended, "second")
    stale = extract(initial, "stale")
    assert calls == ["103"]
    changed = commit(extended, proposal, "second")
    assert changed["head"] != first_result["head"]
    assert commit(extended, proposal, "second") == changed
    with pytest.raises(RuntimeError, match="stale Bronze extract"):
        commit(initial, stale, "stale")
    assert commit(extended, extract(extended, "third"), "third") == changed
    assert calls == ["103"]

    with pytest.raises(ValueError, match="removed"):
        extract(initial, "removed")
    with pytest.raises(ValueError, match="policy changed"):
        extract(capture(tmp_path, root, [first.name, second.name], revision="changed"), "policy")
    first.write_text(csv_body(SECOND), encoding="utf-8")
    with pytest.raises(ValueError, match="file changed"):
        extract(extended, "modified")


def test_reject_duplicate_content_and_paths_outside_input_root(tmp_path):
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    root = bronze(tmp_path / "bronze")
    outside = tmp_path / "outside.csv"
    outside.write_text(csv_body(FIRST), encoding="utf-8")
    with pytest.raises(ValueError, match="file path"):
        extract(capture(inputs, root, ["../outside.csv"]), "outside")
    for name in ("one.csv", "two.csv"):
        (inputs / name).write_bytes(outside.read_bytes())
    with pytest.raises(ValueError, match="duplicate B5 input file content"):
        extract(capture(inputs, root, ["one.csv", "two.csv"]), "duplicate")


def test_failed_file_list_leaves_bronze_unchanged(tmp_path):
    first = tmp_path / "good.gz"
    invalid = tmp_path / "bad.gz"
    line = ('example.invalid - - [01/Jul/1995:00:00:02 -0400] '
            '"GET /synthetic HTTP/1.0" 200 12\n').encode()
    first.write_bytes(gzip.compress(line))
    invalid.write_bytes(gzip.compress(line + line)[:-4])
    root = bronze(tmp_path / "bronze")
    reader = capture(tmp_path, root, [first.name, invalid.name], source_id="nasa_http", project=lambda _: 2)
    with pytest.raises(OSError, match="gzip"):
        extract(reader, "broken")
    with b2_capture.catalog(root) as catalog:
        assert catalog.load_table(b2_capture.LOG).current_snapshot() is None
    assert not list(tmp_path.glob("b5-file-*"))


class FixtureStageStore:
    def __init__(self, path):
        self.path = path
        with closing(sqlite3.connect(path)) as conn, conn:
            conn.executescript("""
                CREATE TABLE refresh_stage (dag_id TEXT, run_id TEXT, stage TEXT, ref TEXT, body TEXT,
                    PRIMARY KEY (dag_id, run_id, stage));
                CREATE TABLE refresh_head (singleton INTEGER, version TEXT);
                INSERT INTO refresh_head VALUES (1, NULL);
                CREATE TABLE gold (event_day TEXT, event_count INTEGER, amount_minor_sum INTEGER);
                CREATE TABLE applied (event_id TEXT);
            """)

    @contextmanager
    def transaction(self):
        with closing(sqlite3.connect(self.path)) as conn, conn:
            yield StageTransaction(conn)


def stages_through_quality(store, reader, run, revision):
    runtime = BatchRefresh(store=store, capture=reader, config=json.loads(CONFIG_BYTES),
                           config_sha256=MODEL_HASH, revision=revision)
    previous = None
    for stage in STAGES[:-1]:
        args = dict(dag_id="batch_refresh", run_id=run,
                    data_interval_start=datetime(2025, 1, 2, tzinfo=UTC),
                    data_interval_end=datetime(2025, 1, 2, 0, 10, tzinfo=UTC), previous=previous)
        previous = runtime.run_stage(stage, **args)
        assert runtime.run_stage(stage, **args) == previous
    assert previous["passed"] is True
    with store.transaction() as tx:
        assert tx.load("batch_refresh", run, "publish") is None
        assert tx.published() == {"version": None, "gold": [], "applied": []}
        return {
            stage: json.loads(tx.load("batch_refresh", run, stage)[1])["payload"]
            for stage in STAGES[:-1]
        }


def test_same_refresh_backend_with_owned_postgres_and_independent_oracle(tmp_path):
    if "B5_TEST_ROOT" not in os.environ:
        pytest.skip("run with the private Unix-only B5 evidence launcher")
    import psycopg

    root = Path(os.environ["B5_TEST_ROOT"])
    socket_dir = root / "s"
    assert root.resolve(strict=True) == root
    for path in (root, socket_dir, socket_dir / ".s.PGSQL.5432", root / "pg/data"):
        entry = path.lstat()
        assert entry.st_uid == os.getuid() and stat.S_IMODE(entry.st_mode) == 0o700
    endpoint = (socket_dir / ".s.PGSQL.5432").lstat()
    assert stat.S_ISSOCK(endpoint.st_mode)
    assert not any(key.startswith("PG") for key in os.environ)

    def connect(user, options="-c timezone=UTC"):
        fd = os.open(socket_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            actual = os.stat(".s.PGSQL.5432", dir_fd=fd, follow_symlinks=False)
            assert (actual.st_dev, actual.st_ino) == (endpoint.st_dev, endpoint.st_ino)
            return psycopg.connect(host=f"/proc/self/fd/{fd}", port=5432, dbname="postgres",
                                   user=user, connect_timeout=3, autocommit=True, options=options)
        finally:
            os.close(fd)

    file_store = FixtureStageStore(tmp_path / "file.sqlite")
    pg_store = FixtureStageStore(tmp_path / "db.sqlite")
    fbronze = bronze(tmp_path / "file-bronze")
    pbronze = bronze(tmp_path / "pg-bronze")
    db_input = IcebergEventCapture(
        lambda: connect("fixture_reader", "-c timezone=UTC -c default_transaction_read_only=on"),
        pbronze, tmp_path,
    )
    totals = defaultdict(list)
    expected_keys = set()
    paths = []
    with connect("fixture_admin") as admin:
        assert admin.execute("SELECT inet_server_addr(), inet_server_port()").fetchone() == (None, None)
        assert str(admin.execute("SELECT system_identifier FROM pg_control_system()").fetchone()[0]) == (
            os.environ["B5_TEST_SYSTEM_ID"]
        )
        admin.execute("CREATE ROLE fixture_reader LOGIN")
        admin.execute("CREATE SCHEMA b2")
        admin.execute("""CREATE TABLE b2.app_events (
            event_id text PRIMARY KEY, seq bigint NOT NULL, created_at timestamptz NOT NULL,
            payload text NOT NULL, data_origin text NOT NULL)""")
        admin.execute("GRANT USAGE ON SCHEMA b2 TO fixture_reader")
        admin.execute("GRANT SELECT ON b2.app_events TO fixture_reader")
        for index, events in enumerate((FIRST, SECOND), 1):
            name = f"incoming-{index}.csv"
            path = tmp_path / name
            path.write_text(csv_body(events), encoding="utf-8")
            digest = sha256(path.read_bytes()).hexdigest()
            paths.append(name)
            for n, (timestamp, _, amount) in enumerate(events, 1):
                key = expected_id(digest, n)
                expected_keys.add(key)
                totals[timestamp[:10]].append(amount)
                admin.execute("INSERT INTO b2.app_events VALUES (%s,%s,%s,%s,%s)",
                              (key, n, timestamp, json.dumps({"amount_minor": amount}), "replay"))
            reader = capture(tmp_path, fbronze, paths)
            revision = f"file-test:{reader.source_config_sha256}:{reader.policy_sha256}"
            files = stages_through_quality(file_store, reader, f"run-{index}", revision)
            db = stages_through_quality(pg_store, db_input, f"run-{index}", "db-test")
            want = [[day, len(values), sum(values)] for day, values in sorted(totals.items())]
            assert files["refresh_gold"]["rows"] == db["refresh_gold"]["rows"] == want
            assert files["refresh_silver"]["events"] == db["refresh_silver"]["events"]
            assert files["compute_impact"]["pending"] == db["compute_impact"]["pending"] == sorted(expected_keys)
            for evidence in (files, db):
                assert {row["data_origin"] for row in evidence["commit_bronze"]["rows"]} == {"replay"}
                assert {row["event_id"] for row in evidence["commit_bronze"]["rows"]} == expected_keys
            checkpoint = files["commit_bronze"]["file_checkpoint"]
            assert set(checkpoint["files"]) == set(paths)
            assert checkpoint["files"][name] == {"sha256": digest, "records": len(events)}
            pg_added = len(db["extract"]["proposal"]) - len(db["extract"]["baseline"])
            file_added = len(files["extract"]["proposal"]) - len(files["extract"]["baseline"])
            assert pg_added == file_added == len(events)
            print(json.dumps(dict(run=index, new_rows=file_added, mart=MART, independent=want,
                                  file=files["refresh_gold"]["rows"], postgres=db["refresh_gold"]["rows"],
                                  checkpoint=checkpoint, equal_keys=len(expected_keys), quality=True,
                                  publish_stage_executed=False), sort_keys=True))
