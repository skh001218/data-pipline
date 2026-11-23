"""첫 게시의 COMMIT 경계와 입력 검사 결과를 연결 대역으로 확인한다."""

from types import SimpleNamespace

import pytest
from psycopg.pq import PipelineStatus, TransactionStatus

from ingest import pg_first_publish as first


_CANDIDATE = "t2_" + "1" * 32
_ALIASES = {role: "t2_" + digit * 32 for role, digit in zip(("ops", "core", "marts"), "234")}


class _CommitResponseLost(RuntimeError):
    """COMMIT 응답을 받지 못한 상황을 나타낸다."""


class _InjectedFailure(RuntimeError):
    """COMMIT 경계에서 주입하는 오류다."""


class _RollbackFailure(RuntimeError):
    """rollback을 확인할 수 없는 상황을 나타낸다."""


class _Connection:
    autocommit = True
    closed = False

    def __init__(self, *, receipt="COMMIT", commit_status=TransactionStatus.IDLE,
                 lose_response=False, fail_rollback=False):
        self.info = SimpleNamespace(
            transaction_status=TransactionStatus.IDLE, pipeline_status=PipelineStatus.OFF,
        )
        self.pgconn = SimpleNamespace(finish=self.close)
        self.receipt = receipt
        self.commit_status = commit_status
        self.lose_response = lose_response
        self.fail_rollback = fail_rollback
        self.executed = []
        self.rollbacks = 0

    def cursor(self, **kwargs):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def execute(self, query, params=None, *, prepare=None):
        self.executed.append(query)
        if query.startswith("BEGIN"):
            self.info.transaction_status = TransactionStatus.INTRANS
        if query == "COMMIT":
            self.info.transaction_status = self.commit_status
            if self.lose_response:
                raise _CommitResponseLost("시험용 비공개 오류 메시지")
            self.statusmessage = self.receipt

    def rollback(self):
        self.rollbacks += 1
        if self.fail_rollback:
            raise _RollbackFailure
        self.info.transaction_status = TransactionStatus.IDLE

    def close(self):
        self.closed = True


@pytest.fixture
def publish(monkeypatch):
    """서버 SQL은 대체하고 공개 함수가 실제 분기와 반환값을 결정하게 한다."""
    def write(_connection, _cursor, _candidate, _targets, _run_id, _owner,
              schema_oids, relation_oids):
        schema_oids.update({name: oid for oid, name in enumerate(_ALIASES.values(), 10)})
        relation_oids[_ALIASES["ops"]] = {"session_index": 20}

    monkeypatch.setattr(first, "_schema_identities", lambda *args: None)
    monkeypatch.setattr(first, "_lock_candidate", lambda *args: {})
    monkeypatch.setattr(first, "_create_and_copy", write)
    monkeypatch.setattr(first, "_candidate_relations", lambda *args: {})

    def call(connection, **overrides):
        return first.publish_first_candidate(connection, **{
            "candidate_schema": _CANDIDATE, "created_schemas": {_CANDIDATE: 1},
            "expected_owner": "fixture_role", "run_id": "fixture-run",
            "target_aliases": _ALIASES, **overrides,
        })

    return call


@pytest.mark.parametrize("receipt,commit_status,lose_response,error_type", [
    ("COMMIT", TransactionStatus.IDLE, True, "_CommitResponseLost"),
    ("ROLLBACK", TransactionStatus.IDLE, False, "_FirstPublishValidationError"),
    ("COMMIT", TransactionStatus.UNKNOWN, False, "_FirstPublishValidationError"),
])
def test_commit_unconfirmed_holds_and_closes(
    publish, monkeypatch, receipt, commit_status, lose_response, error_type,
):
    after_commit = []
    monkeypatch.setattr(first, "_after_commit", after_commit.append)
    connection = _Connection(
        receipt=receipt, commit_status=commit_status, lose_response=lose_response,
    )
    result = publish(connection)

    assert result["status"] == "hold"
    assert result["phase"] == "commit"
    assert result["error_type"] == error_type
    assert result["target_schema_oids"] == dict(zip(_ALIASES.values(), (10, 11, 12)))
    assert "시험용 비공개 오류 메시지" not in str(result)
    assert connection.closed and connection.rollbacks == 0
    assert connection.executed.count("COMMIT") == 1
    assert after_commit == []


def test_confirmed_commit_reports_post_commit_error(publish, monkeypatch):
    def fail(_connection):
        raise _InjectedFailure

    monkeypatch.setattr(first, "_after_commit", fail)
    connection = _Connection()
    result = publish(connection)

    assert result["status"] == "published"
    assert result["phase"] == "after_commit"
    assert result["post_commit_error_type"] == "_InjectedFailure"
    assert result["target_schema_oids"] == dict(zip(_ALIASES.values(), (10, 11, 12)))
    assert result["target_relation_oids"] == {_ALIASES["ops"]: {"session_index": 20}}
    assert not connection.closed and connection.rollbacks == 0


@pytest.mark.parametrize("fail_rollback", [False, True])
def test_before_commit_failure_requires_confirmed_rollback(publish, monkeypatch, fail_rollback):
    def fail(_connection):
        raise _InjectedFailure

    monkeypatch.setattr(first, "_before_commit", fail)
    connection = _Connection(fail_rollback=fail_rollback)
    result = publish(connection)

    assert result["status"] == ("hold" if fail_rollback else "unpublished")
    assert result["phase"] == "before_commit"
    assert result["error_type"] == "_InjectedFailure"
    assert result.get("rollback_error_type") == ("_RollbackFailure" if fail_rollback else None)
    assert ("target_schema_oids" in result) == fail_rollback
    assert "COMMIT" not in connection.executed
    assert connection.rollbacks == 1
    assert connection.closed == fail_rollback


@pytest.mark.parametrize("overrides", [
    {"target_aliases": {**_ALIASES, "ops": "ops"}},
    {"target_aliases": {**_ALIASES, "ops": _CANDIDATE}},
    {"target_aliases": {**_ALIASES, "ops": _ALIASES["core"]}},
    {"target_aliases": {"ops": _ALIASES["ops"]}},
    {"created_schemas": {}},
])
def test_invalid_names_or_source_ledger_execute_no_sql(publish, overrides):
    connection = _Connection()

    assert publish(connection, **overrides)["status"] == "unpublished"
    assert connection.executed == []
    assert connection.rollbacks == 0


def test_unknown_initial_connection_status_holds_without_sql(publish):
    connection = _Connection()
    connection.info.transaction_status = TransactionStatus.UNKNOWN

    result = publish(connection)

    assert (result["status"], result["phase"]) == ("hold", "input")
    assert connection.closed
    assert connection.executed == []
    assert connection.rollbacks == 0
