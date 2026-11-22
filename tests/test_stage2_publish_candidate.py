"""B의 모델 호출, 교체 대상 절단 및 전체 합성 뷰를 오프라인으로 확인한다."""

from contextlib import nullcontext
from datetime import date
import json
from pathlib import Path
import re
import subprocess
from types import SimpleNamespace

import duckdb
from psycopg.pq import PipelineStatus, TransactionStatus
import pytest


_DAY = date(2019, 10, 2)
_EMPTY_START = date(2019, 9, 30)
_TARGET, _WORK, _CANDIDATE, _COMPOSITE = (f"t2_{n:032x}" for n in range(1, 5))
_MODELS = {
    "dim_date": "date", "dim_time": "time_key", "dim_category": "category_id",
    "dim_user": "user_id", "dim_product": "product_id",
    "dim_product_attr_combo": "attr_combo_sk", "fct_sessions": "session_key",
    "fct_events": "event_date", "fct_orders": "session_key", "fct_order_items": "session_key",
    "mart_daily_kpi": "session_start_date", "mart_funnel_reach": "session_start_date",
    "mart_funnel_ordered": "session_start_date", "session_index": "session_key",
}
_SELECTOR = [
    "+mart_daily_kpi", "+mart_funnel_reach", "+mart_funnel_ordered",
    "+session_index", "+fct_order_items",
]


class _DuckCursor:
    """PostgreSQL 문장의 날짜 표기와 바인딩만 DuckDB 형식으로 바꾼다."""

    def __init__(self, db):
        self.db = db

    def execute(self, statement, params=()):
        query_text = statement.as_string().lstrip()
        query = query_text.replace(' COLLATE pg_catalog."C"', "").replace(
            "pg_catalog.to_char", "to_char",
        )
        # PG ClientCursor처럼 뷰 정의에 바인딩된 모델 이름을 리터럴로 남긴다.
        if query.startswith("CREATE VIEW") and params:
            assert len(params) == 1 and params[0] in _MODELS
            query = query.replace("%s", f"'{params[0]}'")
            params = ()
        result = self.db.execute(query.replace("%s", "?"), params)
        self.description = [SimpleNamespace(name=column[0]) for column in result.description]
        return result


def _seed(db):
    db.execute("CREATE MACRO to_char(ts, fmt) AS strftime(ts, '%Y-%m-%d')")
    for schema in (_TARGET, _WORK, _CANDIDATE, _COMPOSITE):
        db.execute(f"CREATE SCHEMA {schema}")
    db.execute(f"CREATE TABLE {_WORK}.replace_keys(table_name TEXT, key TEXT, PRIMARY KEY(table_name, key))")
    db.execute(f"CREATE TABLE {_WORK}.affected_products(product_id TEXT)")
    db.execute(f"INSERT INTO {_WORK}.affected_products VALUES (' 001 ')")
    db.execute(f"INSERT INTO {_WORK}.replace_keys VALUES ('dim_product_attr_combo', 'old-combo')")
    db.execute(f"CREATE TABLE {_WORK}.dates(date DATE)")
    db.execute(f"INSERT INTO {_WORK}.dates VALUES (?), (?)", (_DAY, _EMPTY_START))
    db.executemany(f"INSERT INTO {_WORK}.replace_keys VALUES (?, ?)", [
        (table, _EMPTY_START.isoformat())
        for table in ("mart_daily_kpi", "mart_funnel_reach", "mart_funnel_ordered")
    ])
    for schema, stamp in ((_TARGET, "old"), (_WORK, "new")):
        db.execute(f"CREATE TABLE {schema}.dim_time AS SELECT range AS time_key FROM range(1440)")
        for table, column in _MODELS.items():
            if table == "dim_time":
                continue
            if table == "mart_daily_kpi":
                db.execute(f"""CREATE TABLE {schema}.{table} (
                    session_start_date DATE, session_scope TEXT, active_users BIGINT,
                    sessions BIGINT, view_sessions BIGINT, cart_sessions BIGINT,
                    purchase_sessions BIGINT, orders BIGINT, approx_revenue NUMERIC,
                    purchase_session_rate_numerator BIGINT, purchase_session_rate_denominator BIGINT,
                    purchase_session_rate NUMERIC, metrics_rule_version TEXT, data_origin TEXT
                )""")
                dates = [_DAY] if schema == _WORK else [_DAY, _EMPTY_START]
                db.executemany(f"""
                    INSERT INTO {schema}.{table}
                    VALUES (?, ?, 1, 1, 1, 1, 1, 1, 12, 1, 1, 1, 'v1', 'real')
                """, [(day, scope) for day in dates for scope in ("final", "all_states")])
                if schema == _WORK:
                    db.execute(f"INSERT INTO {_WORK}.replace_keys VALUES (?, ?)", (table, _DAY.isoformat()))
                continue
            if table == "dim_product_attr_combo":
                db.execute(f"CREATE TABLE {schema}.{table} AS SELECT '{stamp}-combo' AS attr_combo_sk, "
                           "' 001 ' AS product_id UNION ALL SELECT 'keep-combo', '002'")
                continue
            date_key = column in {"date", "event_date", "session_start_date"}
            key_column = f'"{column}" {"DATE" if date_key else "TEXT"}'
            columns = (key_column, "stamp TEXT")
            if schema == _TARGET and table == "fct_events":
                columns = tuple(reversed(columns))
            db.execute(f"CREATE TABLE {schema}.{table} ({', '.join(columns)})")
            keep = "2019-10-01" if date_key else "keep"
            replace = _DAY.isoformat() if date_key else " 001 "
            insert = f'INSERT INTO {schema}.{table} ("{column}", stamp) VALUES (?, ?)'
            db.execute(insert, (keep, f"{stamp}-keep"))
            if schema == _TARGET or table != "fct_orders":
                db.execute(insert, (replace, f"{stamp}-replace"))
            if schema == _WORK:
                db.execute(f"INSERT INTO {_WORK}.replace_keys VALUES (?, ?)", (table, replace))
            elif table in {"mart_funnel_reach", "mart_funnel_ordered"}:
                db.execute(insert, (_EMPTY_START, "old-only"))


@pytest.mark.parametrize("failure", [None, "run", "test"])
def test_build_publish_candidate(monkeypatch, tmp_path, failure):
    """후보는 교체 키만 갖고 검사는 보존 행까지 보며 단계 실패에서 멈춘다."""
    from ingest import publish_candidate

    with duckdb.connect() as db:
        _seed(db)
        cursor = _DuckCursor(db)
        connection = SimpleNamespace(
            transaction=nullcontext, cursor=lambda **_: nullcontext(cursor),
            info=SimpleNamespace(
                user="test-role", pipeline_status=PipelineStatus.OFF,
                transaction_status=TransactionStatus.IDLE,
            ),
        )
        monkeypatch.setattr(publish_candidate, "ClientCursor", lambda *a, **kw: nullcontext(cursor))
        identities = []
        monkeypatch.setattr(publish_candidate, "_schema_identities",
                            lambda *args: identities.append(args[1]))
        calls = []

        def dbt(argv, **options):
            calls.append((argv, options))
            command = argv[4]
            schema = options["env"]["DBT_STAGE2_FIXTURE_SCHEMA"]
            assert schema == (_WORK if command == "run" else _COMPOSITE)
            if command == "test":
                assert db.execute(f"SELECT stamp FROM {_COMPOSITE}.fct_orders").fetchall() == [("old-keep",)]
                for schema in (_CANDIDATE, _COMPOSITE):
                    assert db.execute(f"""
                        SELECT session_scope, active_users, sessions, view_sessions, cart_sessions,
                               purchase_sessions, orders, approx_revenue,
                               purchase_session_rate_numerator, purchase_session_rate_denominator,
                               purchase_session_rate, metrics_rule_version, data_origin
                        FROM {schema}.mart_daily_kpi WHERE session_start_date = ?
                        ORDER BY session_scope
                    """, (_EMPTY_START,)).fetchall() == [
                        (scope, 0, 0, 0, 0, 0, 0, None, 0, 0, None, "v1", "real")
                        for scope in ("all_states", "final")
                    ]
                    assert db.execute(f"""
                        SELECT count(*), sum(orders) FROM {schema}.mart_daily_kpi
                        WHERE session_start_date = ?
                    """, (_DAY,)).fetchone() == (2, 2)
                    for table in ("mart_funnel_reach", "mart_funnel_ordered"):
                        assert db.execute(f"""
                            SELECT count(*) FROM {schema}.{table} WHERE session_start_date = ?
                        """, (_EMPTY_START,)).fetchone() == (0,)
                assert db.execute(f"""
                    SELECT table_name FROM {_CANDIDATE}.replace_keys WHERE key = ? ORDER BY 1
                """, (_EMPTY_START.isoformat(),)).fetchall() == [
                    ("mart_daily_kpi",), ("mart_funnel_ordered",), ("mart_funnel_reach",),
                ]
            stdout = b"model output fixture-private-host\n"
            stderr = b"diagnostic output fixture-private-password\n"
            if command == failure == "test":
                raise subprocess.TimeoutExpired(
                    argv, options["timeout"], output=stdout + b"cut fixture-priv",
                    stderr=stderr,
                )
            return subprocess.CompletedProcess(argv, int(command == failure), stdout, stderr)

        monkeypatch.setattr(publish_candidate.subprocess, "run", dbt)
        scope = SimpleNamespace(
            work_schema=_WORK, context_table="context", replace_keys_table="replace_keys",
            affected_products_table="affected_products", affected_dates_table="dates",
            affected_sessions_table="sessions", processed_date=_DAY, range_end_date=_DAY,
        )
        oids = dict(zip((_TARGET, _WORK, _CANDIDATE, _COMPOSITE), range(1, 5), strict=True))
        args = dict(
            target_schema=_TARGET, candidate_schema=_CANDIDATE, composite_schema=_COMPOSITE,
            created_schemas=oids, run_id="offline", profiles_dir=tmp_path,
            dbt_env={
                "DBT_STAGE2_PROFILE": "stage2_fixture",
                "DBT_STAGE2_FIXTURE_SCHEMA": _TARGET,
                "DBT_ENV_SECRET_STAGE2_HOST": "fixture-private-host",
                "DBT_ENV_SECRET_STAGE2_PASSWORD": "fixture-private-password",
                "DBT_ENV_SECRET_EMPTY": "",
            },
        )
        if failure:
            with pytest.raises(RuntimeError, match=rf"dbt {failure}"):
                publish_candidate.build_publish_candidate(connection, scope, **args)
        else:
            publish_candidate.build_publish_candidate(connection, scope, **args)
        assert identities and all(identity == oids for identity in identities)
        assert [argv[4] for argv, _ in calls] == (["run"] if failure == "run" else ["run", "test"])
        for argv, options in calls:
            start = argv.index("--select") + 1
            assert argv[start:start + len(_SELECTOR)] == _SELECTOR
            assert json.loads(argv[argv.index("--vars") + 1]) == {
                "stage2_run_id": "offline", "stage2_source_schema": _WORK,
                "stage2_source_table": "context", "stage2_processed_date": "2019-10-02",
                "stage2_range_end_date": "2019-10-02",
            }
            command = argv[4]
            schema = options["env"]["DBT_STAGE2_FIXTURE_SCHEMA"]
            saved = (tmp_path / f"dbt-{schema}-{command}.log").read_bytes()
            assert b"model output [REDACTED]" in saved
            assert b"diagnostic output [REDACTED]" in saved
            assert b"fixture-priv" not in saved
            if command == failure == "test":
                assert b"TimeoutExpired" in saved and b"cut [REDACTED]" in saved
            elif command == failure:
                assert b"exit=1" in saved
            assert options["shell"] is False and options["stdout"] == subprocess.PIPE
            assert options["stderr"] == subprocess.PIPE
        assert len(list(tmp_path.glob("dbt-*.log"))) == len(calls)
        if failure is None:
            run_log = tmp_path / f"dbt-{_WORK}-run.log"
            saved = run_log.read_bytes()
            with pytest.raises(RuntimeError, match="dbt run"):
                publish_candidate._dbt("run", scope, _WORK, "offline", tmp_path, args["dbt_env"])
            assert len(calls) == 2 and run_log.read_bytes() == saved
        # 고정 모델의 ref를 실제로 따라가서 선택자 변경으로 인한 13개 회귀를 확인한다.
        project = Path(calls[0][0][calls[0][0].index("--project-dir") + 1])
        pending = [selector[1:] for selector in _SELECTOR]
        selected = set()
        while pending:
            model = pending.pop()
            if model not in selected:
                selected.add(model)
                pending.extend(re.findall(
                    r"ref\('([^']+)'\)", (project / "models" / f"{model}.sql").read_text(),
                ))
        assert selected == set(_MODELS)

        if failure == "run":
            assert db.execute("SELECT count(*) FROM information_schema.tables WHERE table_schema = ?",
                              (_CANDIDATE,)).fetchone() == (0,)
            return
        for schema, tables in ((_CANDIDATE, {*_MODELS, "replace_keys"}), (_COMPOSITE, set(_MODELS))):
            assert {name for (name,) in db.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = ?", (schema,),
            ).fetchall()} == tables
        assert db.execute(f"SELECT count(*) FROM {_COMPOSITE}.dim_time").fetchone() == (1440,)
        assert db.execute(f"SELECT stamp FROM {_COMPOSITE}.fct_events ORDER BY event_date").fetchall() == [
            ("old-keep",), ("new-replace",),
        ]
        assert db.execute(f"SELECT stamp FROM {_TARGET}.fct_events ORDER BY event_date").fetchall() == [
            ("old-keep",), ("old-replace",),
        ]
        assert db.execute(f"SELECT count(*) FROM {_CANDIDATE}.fct_orders").fetchone() == (0,)
        assert db.execute(f"SELECT key FROM {_CANDIDATE}.replace_keys WHERE table_name = 'fct_orders'").fetchall() == [
            (" 001 ",),
        ]
        assert db.execute(f"SELECT key FROM {_CANDIDATE}.replace_keys WHERE table_name = 'dim_product_attr_combo' "
                          "ORDER BY key").fetchall() == [("new-combo",), ("old-combo",)]
        assert db.execute(f"SELECT attr_combo_sk FROM {_COMPOSITE}.dim_product_attr_combo ORDER BY 1").fetchall() == [
            ("keep-combo",), ("new-combo",),
        ]
