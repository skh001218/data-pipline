"""실제 PostgreSQL에 접속하지 않고 합성 후보 게시의 SQL과 결과 판정을 확인한다."""

from types import SimpleNamespace

import pytest
from psycopg.pq import PipelineStatus, TransactionStatus

from ingest import pg_publish


_CANDIDATE = "t2_" + "a" * 32
_TARGET = "t2_" + "b" * 32
_PREVIOUS = "t2_" + "c" * 32
_SCHEMAS = {_CANDIDATE: 101, _TARGET: 102, _PREVIOUS: 103}
_KEYS = {
    "dim_date": ("date", 1082),
    "dim_time": ("time_key", 23),
    "dim_category": ("category_id", 20),
    "dim_user": ("user_id", 25),
    "dim_product": ("product_id", 25),
    "dim_product_attr_combo": ("attr_combo_sk", 25),
    "fct_events": ("event_date", 1082),
    "fct_sessions": ("session_key", 25),
    "fct_orders": ("session_key", 25),
    "fct_order_items": ("session_key", 25),
    "session_index": ("session_key", 25),
    "mart_daily_kpi": ("session_start_date", 1082),
    "mart_funnel_reach": ("session_start_date", 1082),
    "mart_funnel_ordered": ("session_start_date", 1082),
}
_ORIGIN = {
    "fct_events", "fct_sessions", "fct_orders", "fct_order_items",
    "mart_daily_kpi", "mart_funnel_reach", "mart_funnel_ordered",
}


class _FixtureConnection:
    """SQL을 기록하고 카탈로그와 트랜잭션 상태를 소규모로 대체한다."""

    def __init__(self):
        self.info = SimpleNamespace(
            user="fixture_owner",
            transaction_status=TransactionStatus.IDLE,
            pipeline_status=PipelineStatus.OFF,
        )
        self.pgconn = SimpleNamespace(finish=self.close)
        self.autocommit = False
        self.closed = False
        self.commands = []
        self.rollback_calls = 0
        self.commit_calls = 0
        self.commit_lost = False
        self.rollback_lost = False
        self.bad_marker = False
        self.bad_owner = False
        self.no_write_privilege = False
        self.bad_oid = False
        self.different_column = False
        self.nonreal = False
        self.outside = False
        self.previous_exists = False
        self.keys = [("fct_sessions", " 007|X "), ("dim_category", "7"),
                     ("fct_events", "2019-10-01"), ("dim_date", "2019-10-01")]

    def cursor(self, *, row_factory):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return None

    def close(self):
        self.closed = True
        self.info.transaction_status = TransactionStatus.UNKNOWN

    def rollback(self):
        self.rollback_calls += 1
        if self.rollback_lost:
            raise ConnectionError("시험용 원문")
        self.info.transaction_status = TransactionStatus.IDLE

    def execute(self, statement, params=None, **_):
        if not isinstance(statement, str):
            statement = statement.as_string(None)
        query = " ".join(statement.split())
        self.commands.append((query, params))
        self.rows = []
        self.statusmessage = None
        if query == "COMMIT":
            self.commit_calls += 1
            if self.commit_lost:
                raise ConnectionError("시험용 원문")
            self.info.transaction_status = TransactionStatus.IDLE
            self.statusmessage = "COMMIT"
        elif query.startswith(("SET TRANSACTION", "BEGIN")):
            self.info.transaction_status = TransactionStatus.INTRANS
        elif "FROM pg_catalog.pg_namespace AS n" in query:
            self.rows = [
                (name, oid + int(self.bad_oid and name == _TARGET),
                 "다른 소유자" if self.bad_owner and name == _TARGET else "fixture_owner",
                 "다른 표식" if self.bad_marker and name == _TARGET else "elp-stage2-owned")
                for name, oid in _SCHEMAS.items()
            ]
        elif "FROM pg_catalog.pg_class AS c" in query:
            self.rows = [
                (schema, table, oid, not (self.no_write_privilege and schema == _TARGET))
                for schema, table, oid, _ in self._relations()
            ]
            if self.previous_exists:
                self.rows.append((_PREVIOUS, "fct_events", 301, True))
        elif "FROM pg_catalog.pg_attribute AS a" in query:
            for schema, table, oid, _ in self._relations():
                columns = {"table_name": 25, "key": 25} if table == "replace_keys" else dict([_KEYS[table]])
                if table == "dim_time":
                    columns.update(hour=23, minute=23)
                if table in _ORIGIN:
                    columns["data_origin"] = 25
                if self.different_column and schema == _TARGET and table == "dim_user":
                    columns["user_id"] = 20
                self.rows.extend((oid, name, typ, -1, 100 if typ == 25 else 0, "", "") for name, typ in columns.items())
        elif 'SELECT "table_name", "key" FROM' in query:
            self.rows = list(self.keys)
        elif "data_origin" in query and "SELECT EXISTS" in query:
            self.rows = [(self.nonreal,)]
        elif "SELECT EXISTS" in query and "NOT EXISTS" in query:
            self.rows = [(self.outside,)]
        elif "FROM pg_catalog.pg_constraint AS f" in query:
            self.rows = [(False,)]
        elif "count(DISTINCT time_key)" in query:
            self.rows = [(True,)]
        return self

    @staticmethod
    def _relations():
        return [
            (schema, table, 200 + 30 * index + number, True)
            for index, schema in enumerate((_CANDIDATE, _TARGET))
            for number, table in enumerate([*_KEYS] + (["replace_keys"] if index == 0 else []))
        ]

    def fetchall(self):
        return self.rows

    def fetchone(self):
        return self.rows[0]

    @property
    def writes(self):
        return [command for command in self.commands if command[0].startswith(("CREATE", "DELETE", "INSERT", "DROP"))]


def _publish(connection, **overrides):
    kwargs = dict(candidate_schema=_CANDIDATE, target_schema=_TARGET, previous_schema=_PREVIOUS,
                  created_schemas=_SCHEMAS)
    return pg_publish.publish_fixture_candidate(connection, **(kwargs | overrides))


def test_publish_backs_up_and_replaces_only_matching_keys():
    connection = _FixtureConnection()
    assert _publish(connection)["status"] == "published"
    writes = connection.writes
    assert len(writes) == 42
    assert all(query.startswith("CREATE TABLE") and "IF NOT EXISTS" not in query for query, _ in writes[:14])
    assert all(query.startswith("DELETE") for query, _ in writes[14:28])
    assert all(query.startswith("INSERT") for query, _ in writes[28:])
    backups = {params[0]: query for query, params in writes[:14] if params}
    deletions = {params[0]: query for query, params in writes[14:28] if params}
    assert set(backups) == set(deletions) == set(_KEYS) - {"dim_time"}
    for table in backups:
        backup_scope = backups[table].split(" WHERE ", 1)[1]
        assert backup_scope == deletions[table].split(" WHERE ", 1)[1]
        assert 'k."key"' in backup_scope and '"replace_keys"' in backup_scope
    assert " WHERE " not in next(query for query, params in writes[14:28] if params is None)
    delete_order = list(deletions)
    assert delete_order.index("fct_order_items") < delete_order.index("fct_orders")
    assert delete_order.index("fct_events") < delete_order.index("dim_date")
    assert '"dim_date"' in writes[28][0] and '"session_index"' in writes[-1][0]
    for operation in ("CREATE", "DELETE"):
        sessions = next(query for query, _ in writes if query.startswith(operation) and '"fct_sessions" AS' in query)
        events = next(query for query, _ in writes if query.startswith(operation) and '"fct_events" AS' in query)
        assert 'r."session_key" COLLATE pg_catalog."C"' in sessions
        assert 'k."key"' in sessions and '"replace_keys"' in sessions
        assert 'pg_catalog.to_char(r."event_date"::timestamp' in events
        assert "YYYY-MM-DD" in events
    assert all(" 007|X " not in query for query, _ in connection.commands)
    assert connection.commit_calls == 1 and connection.rollback_calls == 0


@pytest.mark.parametrize("changes", [
    {"candidate_schema": "core"},
    {"previous_schema": _TARGET},
    {"created_schemas": {_CANDIDATE: 101, _TARGET: 102}},
])
def test_invalid_fixture_inputs_do_not_touch_connection(changes):
    connection = _FixtureConnection()
    assert _publish(connection, **changes)["status"] == "unpublished"
    assert connection.commands == []


def test_busy_connection_leaves_the_callers_transaction_alone():
    connection = _FixtureConnection()
    connection.info.transaction_status = TransactionStatus.INTRANS
    assert _publish(connection)["status"] == "unpublished"
    assert connection.commands == [] and connection.rollback_calls == 0


@pytest.mark.parametrize("attribute,value", [
    ("bad_marker", True), ("bad_owner", True), ("bad_oid", True),
    ("no_write_privilege", True), ("different_column", True),
    ("outside", True), ("nonreal", True), ("previous_exists", True),
    ("keys", [("other_table", "7")]), ("keys", [("dim_time", "1")]),
    ("keys", [("dim_category", "007")]), ("keys", [("fct_events", "2019-02-29")]),
    ("keys", [("dim_user", "A"), ("dim_user", "A")]),
])
def test_validation_failure_writes_nothing(attribute, value):
    connection = _FixtureConnection()
    setattr(connection, attribute, value)
    result = _publish(connection)
    assert result["status"] == "unpublished"
    assert connection.writes == []
    assert connection.commit_calls == 0 and connection.rollback_calls == 1


@pytest.mark.parametrize("rollback_lost,expected", [(False, "unpublished"), (True, "hold")])
def test_pre_commit_failure_requires_confirmed_rollback(monkeypatch, rollback_lost, expected):
    connection = _FixtureConnection()
    connection.rollback_lost = rollback_lost

    def fail(_):
        raise ValueError("시험용 원문")

    monkeypatch.setattr(pg_publish, "_before_commit", fail)
    result = _publish(connection)
    assert result["status"] == expected and result["phase"] == "before_commit"
    assert connection.writes and connection.rollback_calls == 1 and connection.commit_calls == 0
    assert connection.closed is rollback_lost
    assert "시험용 원문" not in repr(result)


def test_commit_response_lost_consumes_connection_without_retry_or_rollback():
    connection = _FixtureConnection()
    connection.commit_lost = True
    assert _publish(connection) == {
        "status": "hold", "phase": "commit", "error_type": "ConnectionError",
    }
    assert connection.closed
    assert connection.commit_calls == 1 and connection.rollback_calls == 0
    assert all(not query.startswith("DROP") for query, _ in connection.writes)


def test_post_commit_error_preserves_published_result(monkeypatch):
    connection = _FixtureConnection()

    def fail(_):
        raise ValueError("시험용 원문")

    monkeypatch.setattr(pg_publish, "_after_commit", fail)
    assert _publish(connection) == {
        "status": "published", "phase": "after_commit", "post_commit_error_type": "ValueError",
    }
    assert connection.commit_calls == 1 and connection.rollback_calls == 0
