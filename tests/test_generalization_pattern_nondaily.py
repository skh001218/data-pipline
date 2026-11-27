"""새 비일별 정의만 검증한다. DB·네트워크 없이 실제 dbt/MetricFlow를 사용한다."""

import json
import re
from pathlib import Path
import subprocess
import sys
import tempfile
import textwrap

import pytest

from generalization.pattern_nondaily import build_spec


ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("pattern,key", [("session_summary", "session_key"), ("customer_summary", "actor_id")])
def test_original_grain_and_fixed_target(pattern, key):
    spec = build_spec(pattern, database="fixture_db", schema="fixture_schema")
    assert spec["group_by_names"] == ("g08_" + pattern + "__" + key,)
    assert spec["physical_target"] == f'"fixture_db"."fixture_schema"."{pattern}"'
    assert "alias='" + pattern + "'" in spec["model_sql"]
    assert "data_origin" in spec["metric"]["filter"]
    assert "source_id" in spec["metric"]["filter"]
    if pattern == "customer_summary":
        assert spec["where_constraints"] == ()
        assert spec["compiler_compatible"] is False
        assert "agg_time_dimension" in spec["limitation"]
        assert spec["time_filter"] is None
        assert "defaults" not in spec["semantic_model"]
        assert all(d["type"] != "time" for d in spec["semantic_model"]["dimensions"])
    else:
        assert spec["compiler_compatible"] is True
        assert spec["where_constraints"] == (spec["time_filter"]["where_template"],)
        assert spec["time_filter"]["required"] is True
        assert "event_date" not in repr(spec)
    spec["semantic_model"]["measures"].clear()
    assert build_spec(pattern, database="fixture_db", schema="fixture_schema")["semantic_model"]["measures"]


@pytest.mark.parametrize("bad", ["", "a.b", "x'", "x;select", "x-y", "한글", "a" * 64, None, True])
def test_reject_identifier_without_echo(bad):
    for kwargs in ({"database": bad, "schema": "valid"}, {"database": "valid", "schema": bad}):
        with pytest.raises(ValueError, match="^database/schema는"):
            build_spec("session_summary", **kwargs)


def test_reject_other_patterns():
    for pattern in ("top_objects", [], None):
        with pytest.raises(ValueError, match="^지원하지 않는 비일별 패턴입니다$"):
            build_spec(pattern, database="fixture_db", schema="fixture_schema")


WORKER = textwrap.dedent('''
    import sys
    attempts = []
    def guard(event, args):
        if event in ('socket.connect', 'socket.connect_ex', 'socket.getaddrinfo', 'urllib.Request'):
            attempts.append(event)
            raise RuntimeError('offline access forbidden')
    sys.addaudithook(guard)
    import json
    from pathlib import Path
    import yaml
    from dbt.cli.main import dbtRunner
    from dbt.adapters.factory import get_adapter_by_type
    from dbt_metricflow.cli.dbt_connectors.adapter_backed_client import AdapterBackedSqlClient
    from metricflow.engine.metricflow_engine import MetricFlowEngine, MetricFlowQueryRequest
    from metricflow_semantics.model.dbt_manifest_parser import parse_manifest_from_dbt_generated_manifest
    from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
    payload = json.loads(sys.argv[1])
    scratch = Path(payload['scratch'])
    spec = payload['spec']
    models = scratch / 'models'
    models.mkdir()
    def write(name, value):
        (scratch / name).write_text(yaml.safe_dump(value), encoding='utf-8')
    write('dbt_project.yml', dict(name='nondaily_offline', version='1.0.0',
          profile='nondaily_offline', **{'config-version': 2, 'model-paths': ['models'],
          'flags': {'send_anonymous_usage_stats': False}, **spec['dbt_project_config']}))
    # 합성 접속 불가 프로필만 쓰며 실제 프로필과 자격증명은 읽지 않는다.
    write('profiles.yml', {'nondaily_offline': {'target': 'offline', 'outputs': {'offline': {
        'type': 'postgres', 'host': '127.0.0.1', 'port': 1, 'user': 'offline',
        'password': 'offline', 'dbname': 'fixture_db', 'schema': 'fixture_schema', 'threads': 1}}}})
    # dbt 기본 custom schema 접두사를 제거하여 요청한 물리 schema를 정확히 검증한다.
    (scratch / 'macros').mkdir()
    for filename, body in spec['dbt_macros'].items():
        (scratch / 'macros' / filename).write_text(body)
    (models / (spec['semantic_model']['name'] + '.sql')).write_text(spec['model_sql'])
    write('models/semantic.yml', {'version': 2, 'semantic_models': [spec['semantic_model']],
                                'metrics': [spec['metric']]})
    # 기존 fixture 방식의 parse 전용 spine이다. 날짜 행을 만들지 않고 쿼리에서도 참조하지 않는다.
    (models / 'nondaily_fixture_spine.sql').write_text('SELECT CAST(NULL AS DATE) AS date_day WHERE FALSE')
    write('models/spine.yml', {'version': 2, 'models': [{'name': 'nondaily_fixture_spine',
        'time_spine': {'standard_granularity_column': 'date_day'},
        'columns': [{'name': 'date_day', 'granularity': 'day'}]}]})
    db_attempts = []
    def forbid_db(*args, **kwargs):
        db_attempts.append('forbidden')
        raise RuntimeError('offline DB access forbidden')
    # parse 전에도 libpq C 경로의 연결과 adapter 실행을 차단한다.
    import psycopg2
    from dbt.adapters.postgres.connections import PostgresConnectionManager
    from dbt.adapters.postgres.impl import PostgresAdapter
    psycopg2.connect = forbid_db
    PostgresConnectionManager.open = forbid_db
    PostgresAdapter.execute = forbid_db
    result = dbtRunner().invoke(['parse', '--no-partial-parse', '--project-dir', str(scratch),
        '--profiles-dir', str(scratch), '--target-path', str(scratch / 'target'),
        '--log-path', str(scratch / 'logs'), '--no-send-anonymous-usage-stats'])
    assert not attempts and not db_attempts
    if payload['pattern'] == 'customer_summary':
        assert not result.success, 'timeless snapshot unexpectedly accepted'
        print('CUSTOMER_REJECTED;network_attempts=0;db_execution=0')
        sys.exit(0)
    assert result.success, 'offline parse failed'
    dbt_manifest = json.loads((scratch / 'target/manifest.json').read_text())
    node = dbt_manifest['nodes']['model.nondaily_offline.' + spec['semantic_model']['name']]
    assert node['database'] == payload['database']
    assert node['schema'] == payload['schema']
    assert node['alias'] == payload['pattern']
    assert node['raw_code'].strip() == spec['model_sql'].strip()
    manifest = parse_manifest_from_dbt_generated_manifest(
        manifest_json_string=(scratch / 'target/semantic_manifest.json').read_text())
    adapter = get_adapter_by_type('postgres')
    adapter.connections.open = forbid_db
    adapter.execute = forbid_db
    engine = MetricFlowEngine(semantic_manifest_lookup=SemanticManifestLookup(manifest),
        sql_client=AdapterBackedSqlClient(adapter))
    where = list(spec['where_constraints'])
    if spec['time_filter']:
        # 테스트 전용 합성 UTC 날짜다. 실제 날짜 기본값은 모듈에 존재하지 않는다.
        where = [value.replace('{session_start_day}', '2024-02-01') for value in where]
    request = MetricFlowQueryRequest.create(metric_names=[spec['metric']['name']],
        group_by_names=spec['group_by_names'], where_constraints=where)
    sql = engine.explain(request).sql_statement.without_descriptions.sql
    assert not attempts
    assert not db_attempts
    print('COMPILED_SQL_BEGIN')
    print(sql)
    print('COMPILED_SQL_END;network_attempts=0;db_execution=0')
''')


@pytest.mark.parametrize("pattern,database,schema", [
    ("session_summary", "fixture_db", "fixture_schema"),
    ("session_summary", "FixtureDB", "FixtureSchema"),
    ("customer_summary", "fixture_db", "fixture_schema"),
])
def test_actual_offline_explain(pattern, database, schema):
    spec = build_spec(pattern, database=database, schema=schema)
    # 생성 임시 산출물도 지정 작업 경로 안에서만 만들고 테스트 종료 시 제거한다.
    with tempfile.TemporaryDirectory(prefix="non-daily-", dir=ROOT) as scratch:
        env = {"DBT_SEND_ANONYMOUS_USAGE_STATS": "false", "DO_NOT_TRACK": "1",
               "METRICFLOW_CLIENT_EMAIL": "anonymous", "NO_COLOR": "1", "TERM": "dumb",
               "PYTHONDONTWRITEBYTECODE": "1", "TMPDIR": scratch}
        result = subprocess.run([sys.executable, "-I", "-B", "-c", WORKER,
                                 json.dumps({"scratch": scratch, "spec": spec, "pattern": pattern, "database": database, "schema": schema})],
                                cwd=scratch, env=env, capture_output=True, text=True, timeout=40)
    assert result.returncode == 0, result.stdout + result.stderr
    if pattern == 'customer_summary':
        assert 'CUSTOMER_REJECTED;network_attempts=0;db_execution=0' in result.stdout
        assert 'Aggregation time dimension for measure g08_customer_summary_value is not set' in result.stdout
        assert 'COMPILED_SQL_BEGIN' not in result.stdout
        return
    sql = result.stdout.split('COMPILED_SQL_BEGIN\n', 1)[1].split('COMPILED_SQL_END', 1)[0]
    assert spec['physical_target'] in sql
    assert "data_origin" in sql and "'real'" in sql
    source = "nasa_http" if pattern == "session_summary" else "online_retail_ii"
    assert "source_id" in sql and "'" + source + "'" in sql
    assert "MAX(" in sql.upper()
    assert "spine" not in sql.lower()
    assert "metric_time" not in sql.lower()
    assert "GROUP BY" in sql.upper()
    if pattern == "session_summary":
        assert "'2024-02-01'" in sql and "INTERVAL '1 day'" in sql
        assert "session_start_utc" in sql
        assert "event_date" not in sql
        # 모든 집계 노드가 원래 키 하나만 그룹화하며 시간 그레인은 숨겨 넣지 않는다.
        groups = re.findall(r"GROUP BY\s+([^\n]+)", sql, re.IGNORECASE)
        assert groups
        assert all(group.strip() in ("g08_session_summary__session_key", "1") for group in groups)

        # 실제 NASA 컴파일 결과를 식별자를 밖에 반환하지 않는 비교기에 넘긴다.
        from sqlglot import parse_one
        from generalization.pattern_compare import comparison_sql
        assert [col.alias_or_name for col in parse_one(sql, read='postgres').expressions] == [
            *spec['group_by_names'], spec['metric']['name']]
        comparison = comparison_sql(sql, sql, len(spec['group_by_names']))
        assert len(parse_one(comparison, read='postgres').expressions) == 6
