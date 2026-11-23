"""합성 커서에서 등록 레이아웃, 교체 SQL 및 COMMIT 경계를 확인한다."""

from types import SimpleNamespace

import pytest
from psycopg.pq import PipelineStatus, TransactionStatus

from ingest import pg_incremental_publish as incremental
from ingest.pg_first_publish import _REGISTRY, _TABLES_BY_ROLE
from ingest.pg_publish import _DATE_TABLES, _INSERT_ORDER, _KEY_COLUMNS, _ORIGIN_TABLES


_ALIASES = {role: "t2_" + digit * 32 for role, digit in zip(_TABLES_BY_ROLE, "123")}
_CANDIDATE = "t2_" + "a" * 32
_PREVIOUS = "t2_" + "b" * 32
_OWNER = "fixture_role"
_RUN = "incremental-run"
_OIDS = {schema: number for number, schema in enumerate(_ALIASES.values(), 11)}
_NAMES = {table: _ALIASES[role] for role, tables in _TABLES_BY_ROLE.items() for table in tables}
_RELATIONS = {table: number for number, table in enumerate(_INSERT_ORDER, 101)}
_BIRTH_RUNS = {name: "birth-run" for name in _OIDS}
_PREVIOUS_OIDS = {table: number for number, table in enumerate(_INSERT_ORDER, 301)}


class _InjectedFailure(RuntimeError):
    """커밋 경계에서 주입할 비공개 오류다."""


class _Connection:
    autocommit = True
    closed = False
    connection = None

    def __init__(self, problem=None):
        self.problem = problem
        self.info = SimpleNamespace(
            transaction_status=TransactionStatus.IDLE, pipeline_status=PipelineStatus.OFF,
        )
        self.pgconn = SimpleNamespace(finish=self.close)
        self.executed = []
        self.rollbacks = 0
        self.rows = []
        self.rowcount = 0
        self.statusmessage = None
        self.namespace_reads = 0

    def cursor(self, **kwargs):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def execute(self, query, params=None, *, prepare=None):
        query = query if isinstance(query, str) else query.as_string()
        self.executed.append((query, params))
        self.rows = []
        if query.startswith("BEGIN"):
            self.info.transaction_status = TransactionStatus.INTRANS
        elif query == "COMMIT":
            if self.problem == "commit":
                raise _InjectedFailure("비공개 연결 정보")
            self.statusmessage = "ROLLBACK" if self.problem == "commit_tag" else "COMMIT"
            self.info.transaction_status = TransactionStatus.IDLE
        elif "FROM pg_catalog.pg_namespace AS n" in query:
            if "n.nspname = %s" in query:
                self.rows = [(41,)]
            elif "n.nspname <> %s" in query:
                name = params[0][0]
                oid = 21 if name == _CANDIDATE else 41
                self.rows = [(name, oid, _OWNER, "elp-stage2-owned")]
            else:
                self.namespace_reads += 1
                self.rows = [(name, oid) for name, oid in _OIDS.items()]
                if self.problem == "changed_oid" and self.namespace_reads > 1:
                    self.rows[0] = (self.rows[0][0], 99)
        elif "FROM pg_catalog.pg_class AS c" in query:
            if "JOIN pg_catalog.pg_namespace" in query:
                self.rows = [
                    (schema, table, _RELATIONS[table], True) for table, schema in _NAMES.items()
                ] + [(_ALIASES["ops"], _REGISTRY, 801, True)]
            else:
                self.rows = [(table, oid + 100, True) for table, oid in _RELATIONS.items()]
                self.rows.append(("replace_keys", 802, True))
        elif "FROM pg_catalog.pg_attribute" in query:
            self.rows = _column_rows(params[0])
        elif '"created_by_run_id"' in query and query.lstrip().startswith("SELECT"):
            self.rows = [(name, run, True) for name, run in _BIRTH_RUNS.items()]
            if self.problem == "missing_birth":
                self.rows.pop()
        elif query.startswith('SELECT "table_name", "key"'):
            # 새 후보가 비어 있어도 이 원문 키에 해당하는 이전 행은 교체 범위에 남는다.
            self.rows = [("dim_user", " 01 "), ("fct_events", "2019-10-01")]
            if self.problem == "duplicate_key":
                self.rows.append(self.rows[0])
        elif "count(DISTINCT time_key)" in query:
            self.rows = [(True,)]
        elif "SELECT EXISTS" in query:
            self.rows = [(False,)]
        elif query.startswith("CREATE SCHEMA") and self.problem == "previous_exists":
            raise _InjectedFailure("비공개 객체 정보")
        elif query.startswith("INSERT INTO") and f'"{_REGISTRY}"' in query:
            self.rowcount = int(self.problem != "previous_birth_exists")
        elif query.startswith("SELECT pg_catalog.to_regclass"):
            self.rows = [(_PREVIOUS_OIDS[params[0].split(".")[1].strip('"')],)]

    def fetchall(self):
        return self.rows

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def rollback(self):
        self.rollbacks += 1
        if self.problem == "rollback":
            raise _InjectedFailure("비공개 연결 정보")
        self.info.transaction_status = TransactionStatus.IDLE

    def close(self):
        self.closed = True


def _column_rows(requested):
    columns = {}
    for table, oid in _RELATIONS.items():
        if table == "dim_time":
            types = {"time_key": 23, "hour": 23, "minute": 23}
        else:
            types = {_KEY_COLUMNS[table]: 1082 if table in _DATE_TABLES else 25}
        if table in _ORIGIN_TABLES:
            types["data_origin"] = 25
        if table == "fct_events":
            types.update(brand=25, category_code=25)
        columns[oid] = columns[oid + 100] = types
    columns[801] = {"schema_name": 25, "created_by_run_id": 25, "created_at": 1184}
    columns[802] = {"table_name": 25, "key": 25}
    return [
        (oid, name, kind, -1, 100 if kind == 25 else 0, "", "")
        for oid in requested for name, kind in columns[oid].items()
    ]


@pytest.fixture
def publish(monkeypatch):
    """주석용 클라이언트 커서만 연결 대역으로 바꾼다."""
    monkeypatch.setattr(incremental, "ClientCursor", lambda connection: connection)

    def call(connection, **overrides):
        return incremental.publish_registered_candidate(connection, **{
            "candidate_schema": _CANDIDATE, "previous_schema": _PREVIOUS,
            "created_schemas": {_CANDIDATE: 21}, "expected_owner": _OWNER,
            "run_id": _RUN, "target_aliases": _ALIASES, **overrides,
        })

    return call


def test_read_registered_layout_returns_birth_evidence():
    connection = _Connection()
    assert incremental.read_registered_layout(
        connection, expected_owner=_OWNER, target_aliases=_ALIASES,
    ) == {
        "schemas": _ALIASES, "schema_oids": _OIDS,
        "relations": _RELATIONS, "registry_birth_runs": _BIRTH_RUNS,
    }
    assert all(not query.startswith(("CREATE", "INSERT", "DELETE", "COMMIT"))
               for query, _ in connection.executed)


def test_publish_reuses_key_scope_across_roles_and_preserves_birth_rows(publish):
    connection = _Connection()
    result = publish(connection)
    assert result["status"] == "published", result
    assert result["previous_schema"] == _PREVIOUS
    assert result["previous_schema_oid"] == 41
    assert result["previous_relation_oids"] == _PREVIOUS_OIDS
    assert result["previous_identity_confirmed"] is True

    calls = connection.executed
    statements = [query for query, _ in calls]
    locks = [query for query in statements if query.startswith("LOCK")]
    qualified = sorted([(_CANDIDATE, table) for table in (*_INSERT_ORDER, "replace_keys")]
                       + [(schema, table) for table, schema in _NAMES.items()]
                       + [(_ALIASES["ops"], _REGISTRY)])
    assert locks == ["LOCK TABLE " + ", ".join(f'ONLY "{name}"."{table}"' for name, table in qualified)
                     + " IN SHARE ROW EXCLUSIVE MODE"]
    assert statements.count(f'CREATE SCHEMA "{_PREVIOUS}"') == 1
    registry = [(query, params) for query, params in calls
                if query.startswith("INSERT") and f'"{_REGISTRY}"' in query]
    assert len(registry) == 1 and registry[0][1][:2] == (_PREVIOUS, _RUN)
    assert not any(query.startswith(("UPDATE", "DROP")) for query in statements)

    copies = [(query, params) for query, params in calls if query.startswith("CREATE TABLE")]
    deletes = [(query, params) for query, params in calls if query.startswith("DELETE FROM")]
    inserts = [query for query in statements if query.startswith("INSERT") and f'"{_REGISTRY}"' not in query]
    assert len(copies) == len(deletes) == len(inserts) == 14
    assert statements.index(copies[-1][0]) < statements.index(deletes[0][0])
    assert statements.index(deletes[-1][0]) < statements.index(inserts[0])
    for table, (copy, copy_params), (delete, delete_params), insert in zip(
        _INSERT_ORDER, copies, reversed(deletes), inserts, strict=True,
    ):
        target = f'"{_NAMES[table]}"."{table}"'
        assert target in copy and target in delete and target in insert
        assert copy_params == delete_params == (None if table == "dim_time" else (table,))
        if table == "dim_time":
            assert " WHERE " not in copy and " WHERE " not in delete
        if table in _DATE_TABLES:
            assert "pg_catalog.to_char" in copy and "pg_catalog.to_char" in delete
    assert inserts[-1].startswith(f'INSERT INTO "{_ALIASES["ops"]}"."session_index"')
    assert statements[-1] == "COMMIT"


@pytest.mark.parametrize("problem", ["missing_birth", "changed_oid", "duplicate_key", "previous_exists"])
def test_failed_gate_or_existing_previous_keeps_target_untouched(publish, problem):
    connection = _Connection(problem)
    result = publish(connection)
    assert result["status"] == "unpublished"
    assert connection.rollbacks == 1
    assert not any(query.startswith(("COMMENT", "INSERT", "DELETE", "COMMIT"))
                   for query, _ in connection.executed)
    assert "비공개" not in str(result)


def test_existing_previous_birth_is_preserved(publish):
    connection = _Connection("previous_birth_exists")
    result = publish(connection)
    assert (result["status"], result["phase"]) == ("unpublished", "write")
    assert connection.rollbacks == 1
    inserts = [(query, params) for query, params in connection.executed if query.startswith("INSERT")]
    assert len(inserts) == 1
    query, params = inserts[0]
    assert f'"{_REGISTRY}"' in query and "WHERE NOT EXISTS" in query
    assert params == (_PREVIOUS, _RUN, _PREVIOUS)
    assert not any(query.startswith(("UPDATE", "DELETE", "COMMIT"))
                   for query, _ in connection.executed)


def test_aliases_and_previous_are_validated_before_sql(publish):
    connection = _Connection()
    mixed = {**_ALIASES, "ops": "ops"}
    assert publish(connection, target_aliases=mixed)["status"] == "unpublished"
    assert publish(connection, target_aliases=None)["status"] == "unpublished"
    assert publish(connection, previous_schema="prev_" + "가" * 20)["status"] == "unpublished"
    assert connection.executed == []


@pytest.mark.parametrize("problem", [None, "rollback", "commit", "commit_tag", "after_commit"])
def test_publish_transaction_boundary_retains_observations_on_hold(publish, monkeypatch, problem):
    def fail(connection):
        assert any(query.startswith(f'INSERT INTO "{_ALIASES["ops"]}"."session_index"')
                   for query, _ in connection.executed)
        raise _InjectedFailure("비공개 연결 정보")

    if problem in (None, "rollback"):
        monkeypatch.setattr(incremental, "_before_commit", fail)
    if problem == "after_commit":
        monkeypatch.setattr(incremental, "_after_commit", fail)

    connection = _Connection(problem)
    result = publish(connection)
    expected = {None: "unpublished", "after_commit": "published"}.get(problem, "hold")
    assert result["status"] == expected, result
    phase = {"commit": "commit", "commit_tag": "commit", "after_commit": "after_commit"}
    assert result["phase"] == phase.get(problem, "before_commit"), result
    if problem in (None, "rollback"):
        assert result["error_type"] == "_InjectedFailure"
        assert not any(query == "COMMIT" for query, _ in connection.executed)
    assert "비공개" not in str(result)
    assert connection.closed == (expected == "hold")
    assert connection.rollbacks == (1 if problem in (None, "rollback") else 0)
    if expected != "unpublished":
        assert result["previous_schema_oid"] == 41
        assert result["previous_relation_oids"] == _PREVIOUS_OIDS
        assert result["previous_identity_confirmed"] == (expected == "published")
    if problem == "after_commit":
        assert result["post_commit_error_type"] == "_InjectedFailure"
