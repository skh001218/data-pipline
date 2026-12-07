from hashlib import sha256
import json
import sqlite3

import pytest

from db_explorer import custom_sql_fixture
from db_explorer.mart_build_sql import BuildSqlArtifacts, PublicationHead, build_sql_receipt
from nl_mart.sql_allowlist import SqlRejected


PRIMARY = custom_sql_fixture.APPROVED_SQL
CROSS = custom_sql_fixture.CROSS_SQL


def _digest(raw):
    return sha256(raw).hexdigest()


def _canonical(data):
    return json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _args():
    digest = _digest(PRIMARY)
    return {
        "connection_id": "batch", "binding_id": "fixture-binding", "mart_id": "monthly_paid_orders",
        "adapter_revision": "verification", "candidate_ref": "fixture-candidate",
        "context": {"run_id": "검증", "dag_id": "fixture"},
        "source_config": (
            b'{\r\n "source_id": "synthetic_l4", "marts": [{"name": "monthly_paid_orders", '
            b'"op": "custom", "approved_by": "fixture", "approved_at": "2026-12-01T00:00:00Z", '
            + f'"sql_sha256": "{digest}"'.encode() + b"}]}\r\n"
        ),
        "approved_sql": PRIMARY, "approved_sql_sha256": digest, "cross_sql": CROSS,
    }


@pytest.fixture
def observe_sqlite(monkeypatch):
    connect = sqlite3.connect

    def observe(fail_on=None):
        executed = []

        class Connection(sqlite3.Connection):
            def execute(self, statement, *args):
                executed.append(statement.encode("ascii"))
                if statement == fail_on:
                    self.set_authorizer(lambda *_: sqlite3.SQLITE_DENY)
                return super().execute(statement, *args)

        def connect_memory(database):
            assert database == ":memory:"
            return connect(database, factory=Connection)

        monkeypatch.setattr(sqlite3, "connect", connect_memory)
        return executed

    return observe


@pytest.mark.parametrize("cross_sql", [CROSS, None])
def test_executes_exact_bytes_and_returns_canonical_stage_data(observe_sqlite, cross_sql):
    executed = observe_sqlite()
    args = _args() | {"cross_sql": cross_sql}
    fixture = custom_sql_fixture.build_custom_sql_fixture(**args)

    statements = [sql for sql in executed if not sql.startswith((b"PRAGMA ", b"EXPLAIN "))]
    assert statements == ([PRIMARY, CROSS] if cross_sql is not None else [PRIMARY])
    generation = _digest(_canonical(args["context"]).encode())
    head = PublicationHead("batch", "fixture-binding", "monthly_paid_orders", generation,
                           "fixture-candidate", "custom", "verification")
    artifacts = BuildSqlArtifacts(args["source_config"], "sqlite", "full", PRIMARY, cross_sql=cross_sql)
    receipt = build_sql_receipt(head, artifacts)
    quality = _canonical({
        "stage": "check_quality", "context": args["context"], "parent": "fixture-candidate",
        "payload": {"passed": True, "candidate_ref": "fixture-candidate"},
    })
    quality_ref = _digest(quality.encode())
    publish = _canonical({
        "stage": "publish", "context": args["context"], "parent": quality_ref,
        "payload": {"version": "fixture-candidate", "custom_build_sql": {
            "receipt_sha256": receipt, "cross_sql": cross_sql.decode() if cross_sql is not None else None,
        }},
    })
    assert fixture == {
        "generation": generation, "candidate_ref": "fixture-candidate",
        "quality_body": quality, "quality_ref": quality_ref,
        "publish_body": publish, "publish_ref": _digest(publish.encode()),
    }


def test_receipt_uses_exact_config_and_target_connection():
    args = _args()
    baseline = custom_sql_fixture.build_custom_sql_fixture(**args)
    for change in ({"connection_id": "other-target"}, {"source_config": args["source_config"].strip()}):
        changed = custom_sql_fixture.build_custom_sql_fixture(**(args | change))
        assert changed["generation"] == baseline["generation"]
        assert changed["quality_ref"] == baseline["quality_ref"]
        assert changed["publish_ref"] != baseline["publish_ref"]


@pytest.mark.parametrize(("cross_sql", "failed_sql"), [(None, PRIMARY), (CROSS, CROSS)])
def test_failed_execution_cannot_build_evidence(monkeypatch, observe_sqlite, cross_sql, failed_sql):
    executed = observe_sqlite(fail_on=failed_sql.decode("ascii"))

    def unexpected_receipt(*args):
        pytest.fail("A failed SQLite execution reached receipt creation")

    monkeypatch.setattr(custom_sql_fixture, "build_sql_receipt", unexpected_receipt)
    with pytest.raises(SqlRejected) as failure:
        custom_sql_fixture.build_custom_sql_fixture(**(_args() | {"cross_sql": cross_sql}))

    assert failure.value.code == "sqlite_rejected"
    assert executed[-1] == failed_sql


def test_rejects_changed_approval_and_disallowed_cross_before_sqlite(monkeypatch):
    def unexpected_connect(*args):
        pytest.fail("Rejected SQL reached SQLite")

    monkeypatch.setattr(sqlite3, "connect", unexpected_connect)
    with pytest.raises(SqlRejected) as failure:
        custom_sql_fixture.build_custom_sql_fixture(**(_args() | {"approved_sql": PRIMARY.rstrip()}))
    assert failure.value.code == "approval_bytes_changed"

    with pytest.raises(SqlRejected):
        custom_sql_fixture.build_custom_sql_fixture(**(_args() | {"cross_sql": b"DELETE FROM orders"}))


@pytest.mark.parametrize("cross_sql", [CROSS, None])
def test_result_must_match_source_totals(cross_sql):
    wrong = PRIMARY.replace(b"SUM(amount_minor) AS revenue", b"SUM(amount_minor) + 1 AS revenue")
    args = _args() | {"approved_sql": wrong, "approved_sql_sha256": _digest(wrong), "cross_sql": cross_sql}
    with pytest.raises(SqlRejected) as failure:
        custom_sql_fixture.build_custom_sql_fixture(**args)
    assert failure.value.code == "sample_difference"
