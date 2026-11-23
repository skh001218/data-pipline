"""게시 문맥 키 관계의 생성과 소비 배선을 대역으로 확인한다."""

import re
from types import SimpleNamespace
from unittest.mock import MagicMock

from psycopg.pq import PipelineStatus, TransactionStatus
import pytest

from ingest import stage3_day_run as day_run
from test_stage3_context_join import Capture, build_relations


KEY_INDEXES = {
    "date_sessions": ("date_sessions_session_key_uidx", "session_key"),
    "context_users": ("context_users_key_uidx", "key"),
    "context_sessions": ("context_sessions_session_key_uidx", "session_key"),
}


def test_physical_key_helpers_are_indexed_and_analyzed_before_consumption():
    cursor = Capture()
    build_relations(cursor)
    queries = [" ".join(query.split()) for query in cursor.queries]
    relations = {
        name: f'"t2_fixture_work"."{name}"'
        for name in ("date_sessions", "context_users", "context_sessions", "publish_context")
    }

    def matching(pattern):
        return [position for position, query in enumerate(queries) if re.search(pattern, query, re.I)]

    creates = {
        name: matching(rf"^CREATE TABLE {re.escape(relation)} AS\b")
        for name, relation in relations.items()
    }
    missing = [name for name, positions in creates.items() if not positions]
    assert not missing, f"physical key helper CTAS missing: {', '.join(missing)}"

    consumers = ("context_users", "context_sessions", "publish_context")
    analyses = matching(r"^ANALYZE\b")
    assert len(analyses) == len(KEY_INDEXES)
    for (name, (index, column)), consumer in zip(KEY_INDEXES.items(), consumers, strict=True):
        relation = re.escape(relations[name])
        [created] = creates[name]
        [consumed] = creates[consumer]
        [indexed] = matching(
            rf'^CREATE UNIQUE INDEX "{index}" ON {relation}(?: USING btree)?\s*'
            rf'\(\s*"?{column}"?\s*\)\s+NULLS NOT DISTINCT\b'
        )
        [analyzed] = matching(rf"^ANALYZE {relation}\s*;?$")
        assert created < indexed < analyzed < consumed, name
        assert relations[name] in queries[consumed], (name, consumer)


def test_key_helper_inventory_witness_and_cleanup_bind_exact_relations():
    owner = "fixture"
    names = {
        role: f"t2_{oid:032x}" for oid, role in enumerate(("source", "work", "candidate", "composite"), 1)
    }
    created = {name: oid for oid, name in enumerate(names.values(), 1)}
    source_tables = ("current_d",)
    work_tables = (
        "publish_context", "replace_keys", "affected_products", "affected_dates",
        "affected_sessions", "session_index_previous", *KEY_INDEXES,
    )
    tables = {
        "source": source_tables,
        "work": (*work_tables, *day_run._INSERT_ORDER),
        "candidate": (*day_run._INSERT_ORDER, "replace_keys"),
        "composite": day_run._INSERT_ORDER,
    }
    catalog = {}
    index_catalog = {}
    for role, relations in tables.items():
        schema_oid = created[names[role]]
        kind = "v" if role == "composite" else "r"
        objects = {
            table: (kind, schema_oid * 100 + position, owner, "p")
            for position, table in enumerate(relations, 1)
        }
        catalog[schema_oid] = objects
        indexes = {
            table: index for table, (index, _) in KEY_INDEXES.items() if table in relations
        }
        if "replace_keys" in relations:
            indexes["replace_keys"] = "replace_keys_pkey"
        for position, (table, index) in enumerate(indexes.items(), 1):
            index_oid = schema_oid * 100 + 50 + position
            objects[index] = ("i", index_oid, owner, "p")
            column = KEY_INDEXES[table][1] if table in KEY_INDEXES else None
            index_catalog[index_oid] = (objects[table][1], column, column is not None)

    observed_indexes = set()
    mutations = []
    work = catalog[created[names["work"]]]
    scope = SimpleNamespace(
        work_schema=names["work"],
        work_relations={table: work[table][1] for table in work_tables},
        work_indexes={index: work[index][1] for index, _ in KEY_INDEXES.values()},
    )
    receipt = {"copy_rows": 1, "temporary_schemas": [{"name": name} for name in names.values()]}
    source_oid = catalog[created[names["source"]]]["current_d"][1]
    cursor = MagicMock()
    connection = MagicMock(closed=False)
    connection.info = SimpleNamespace(
        transaction_status=TransactionStatus.IDLE, pipeline_status=PipelineStatus.OFF,
    )
    connection.cursor.return_value.__enter__.return_value = cursor

    def execute(statement, params=None, **_):
        text = statement if isinstance(statement, str) else statement.as_string()
        if "FROM pg_catalog.pg_namespace AS n" in text:
            cursor.fetchall.return_value = [(name, created[name], owner, day_run._MARKER) for name in params[0]]
        elif "FROM pg_catalog.pg_class WHERE relnamespace" in text:
            cursor.fetchall.return_value = [(name, *identity) for name, identity in catalog[params[0]].items()]
        elif "FROM pg_catalog.pg_index" in text:
            index_oid, table_oid = params[:2]
            attached_table_oid, column, nulls_not_distinct = index_catalog[index_oid]
            if "indisprimary" in text:
                cursor.fetchone.return_value = (table_oid == attached_table_oid,)
            else:
                assert all(field in text for field in (
                    "indexrelid", "indrelid", "indisunique", "indisvalid", "indnullsnotdistinct",
                ))
                observed_indexes.add((index_oid, table_oid, params[2]))
                cursor.fetchone.return_value = (params[1:] == (attached_table_oid, column) and nulls_not_distinct,)
        elif "SELECT count(*)" in text:
            cursor.fetchone.return_value = (1, 0)
        elif text.startswith("SET TRANSACTION"):
            connection.info.transaction_status = TransactionStatus.INTRANS
        elif text.startswith(("LOCK TABLE", "SELECT * FROM")):
            pass
        elif text.startswith("DROP "):
            mutations.append(text)
        else:
            pytest.fail(f"대역에서 예상하지 못한 SQL: {text}")

    def rollback():
        connection.info.transaction_status = TransactionStatus.IDLE

    cursor.execute.side_effect = execute
    connection.rollback.side_effect = rollback

    def witness():
        return day_run._witness_scratch(connection, names, created, owner, scope, source_oid, receipt)

    ledger = witness()
    expected_indexes = {
        (work[index][1], work[table][1], column) for table, (index, column) in KEY_INDEXES.items()
    }
    assert observed_indexes == expected_indexes
    receipt_work = next(entry["relation_oids"] for entry in receipt["temporary_schemas"]
                        if entry["name"] == names["work"])
    for table, (index, _) in KEY_INDEXES.items():
        assert ledger[names["work"]][index] == work[index]
        assert receipt_work[index] == work[index][1]
        assert receipt_work[table] == work[table][1]

    # 인덱스 소유 역할과 실제 대상 표 OID, NULL 고유성 모두 검증해야 한다.
    table = "context_users"
    index, column = KEY_INDEXES[table]
    original_index = work[index]
    index_oid = original_index[1]
    work[index] = ("i", index_oid, "other-owner", "p")
    with pytest.raises(ValueError, match="정확한 이름·종류·소유자 집합"):
        witness()
    work[index] = original_index
    original_attachment = index_catalog[index_oid]
    for invalid in ((work["date_sessions"][1], column, True), (work[table][1], column, False)):
        index_catalog[index_oid] = invalid
        with pytest.raises(ValueError, match="소속 관계 또는 고유 키"):
            witness()
    with pytest.raises(ValueError, match="소속 관계 또는 고유 키"):
        day_run._cleanup(connection, created, owner, ledger)
    index_catalog[index_oid] = original_attachment

    # 원장 확인 이후 관계가 바뀌면 잠금·삭제 경로의 초기 검증에서 거부한다.
    work["unrecorded"] = ("r", 801, owner, "p")
    with pytest.raises(ValueError, match="정확한 이름·종류·소유자 집합"):
        witness()
    with pytest.raises(ValueError, match="정리 원장과 실제 관계"):
        day_run._cleanup(connection, created, owner, ledger)
    del work["unrecorded"]
    work[index] = ("i", 802, owner, "p")
    index_catalog[802] = original_attachment
    with pytest.raises(ValueError, match="게시 키 인덱스 OID가 범위 준비 이후"):
        witness()
    with pytest.raises(ValueError, match="정리 원장과 실제 관계"):
        day_run._cleanup(connection, created, owner, ledger)
    assert not mutations
