"""고정 등록 정보와 실제 오프라인 컴파일만 검증하며 DB는 실행하지 않는다."""

from copy import deepcopy
from dataclasses import FrozenInstanceError

import pytest

from generalization import catalog
from generalization.pattern_registry import get_pattern, get_metricflow_spec


@pytest.mark.parametrize("pattern_id, expected", [
    ("top_objects", ("nasa_http", "top_objects", ("event_date", "object_id"),
                     "event_count", "event_date", "day")),
    ("session_summary", ("nasa_http", "session_summary", ("session_key",),
                         "event_count", "session_start_utc", "utc_session_start_day")),
    ("ordered_funnel", ("rees46", "mart_funnel_ordered",
                        ("session_start_date", "category_key", "category_id_missing"),
                        "purchase_reach", "session_start_date", "day")),
    ("customer_summary", ("online_retail_ii", "customer_summary", ("actor_id",),
                          "order_count", None, "published_snapshot")),
])
def test_exact_descriptor(pattern_id, expected):
    descriptor = get_pattern(pattern_id)
    assert descriptor.pattern_id == pattern_id
    assert (descriptor.source_id, descriptor.relation, descriptor.grain_columns,
            descriptor.value_column, descriptor.date_column, descriptor.date_scope) == expected
    assert isinstance(descriptor.grain_columns, tuple)
    assert isinstance(descriptor.fixed_filters, tuple)
    with pytest.raises(FrozenInstanceError):
        descriptor.value_column = "other"


def test_fixed_scope_and_explicit_session_absence():
    for name in ("top_objects", "session_summary", "customer_summary"):
        descriptor = get_pattern(name)
        assert descriptor.fixed_filters == (("data_origin", "real"),
                                             ("source_id", descriptor.source_id))
    funnel = get_pattern("ordered_funnel")
    assert funnel.fixed_filters == (("data_origin", "real"), ("session_scope", "final"))
    assert funnel.fixed_step == "purchase"
    session = get_pattern("session_summary")
    assert session.availability == "awaiting_isolated_nasa_session_mart"
    assert "전체 세션" in session.limitation
    assert "UTC" in session.limitation
    assert "snapshot" in get_pattern("customer_summary").limitation


@pytest.mark.parametrize("unknown", ["daily_activity", "daily_revenue", "action_ratio", "", "TOP_OBJECTS",
                                     "top_objects; DROP TABLE x", None, [], {}])
def test_unknown_rejected_without_echoing_input(unknown):
    with pytest.raises(ValueError, match="^지원하지 않는 내부 패턴입니다$"):
        get_pattern(unknown)
    with pytest.raises(ValueError):
        get_metricflow_spec(unknown)


def test_public_catalog_unchanged():
    import importlib
    import generalization.pattern_registry as registry

    before = deepcopy((catalog.SPECS, catalog.PATTERNS))
    importlib.reload(registry)
    for name in ("top_objects", "session_summary", "ordered_funnel", "customer_summary"):
        get_pattern(name)
    assert (catalog.SPECS, catalog.PATTERNS) == before
    assert sum(len(metrics) for _, metrics in catalog.SPECS.values()) == 10


@pytest.mark.parametrize("name", ["session_summary", "customer_summary"])
def test_non_day_shapes_fail_closed_independently(name):
    descriptor = get_pattern(name)
    with pytest.raises(ValueError) as error:
        get_metricflow_spec(name)
    assert str(error.value) == descriptor.limitation
    if name == "customer_summary":
        assert descriptor.date_column is None
        assert "시간 차원" in str(error.value)
    else:
        assert "격리" in str(error.value)


@pytest.mark.parametrize("name", ["top_objects", "ordered_funnel"])
def test_fixed_metricflow_spec_preserves_full_grain(name):
    descriptor = get_pattern(name)
    spec = get_metricflow_spec(name)
    assert spec["metric"]["type"] == "simple"
    assert spec["semantic_model"]["measures"] == [
        {"name": "g08_" + name + "_value", "expr": descriptor.value_column, "agg": "max"}]
    assert spec["group_by_names"] == ("metric_time__day", *(
        "g08_" + name + "__" + column
        for column in descriptor.grain_columns if column != descriptor.date_column))
    assert "data_origin\" = 'real'" in spec["model_sql"]
    if name == "ordered_funnel":
        assert '"session_scope" = \'final\'' in spec["model_sql"]
        assert "category_id_missing" in spec["group_by_names"][-1]
        assert "step" not in spec["model_sql"]
    spec["semantic_model"]["measures"].clear()
    assert get_metricflow_spec(name)["semantic_model"]["measures"]


def test_actual_metricflow_offline_compile(tmp_path):
    """별도 프로세스의 감사 훅으로 접속 시도를 차단하고 explain만 실행한다."""
    import json
    import subprocess
    import sys
    import textwrap

    specs = [get_metricflow_spec(name) for name in ("top_objects", "ordered_funnel")]
    payload = json.dumps({"scratch": str(tmp_path), "specs": specs})
    worker = textwrap.dedent('''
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
        models = scratch / 'models'
        models.mkdir()
        def write(name, value):
            (scratch / name).write_text(yaml.safe_dump(value), encoding='utf-8')
        write('dbt_project.yml', dict(name='g08_offline', version='1.0.0',
              profile='g08_offline', **{'config-version': 2, 'model-paths': ['models'],
              'flags': {'send_anonymous_usage_stats': False}}))
        # 이 프로필은 접속 불가한 합성 설정이며 기존 프로필을 읽지 않는다.
        write('profiles.yml', {'g08_offline': {'target': 'offline', 'outputs': {'offline': {
            'type': 'postgres', 'host': '127.0.0.1', 'port': 1, 'user': 'offline',
            'password': 'offline', 'dbname': 'offline', 'schema': 'offline', 'threads': 1}}}})
        for spec in payload['specs']:
            (models / (spec['semantic_model']['name'] + '.sql')).write_text(spec['model_sql'])
        write('models/semantic.yml', {'version': 2,
            'semantic_models': [s['semantic_model'] for s in payload['specs']],
            'metrics': [s['metric'] for s in payload['specs']]})
        (models / 'g08_time_spine.sql').write_text("select date '2020-01-01' as date_day")
        write('models/spine.yml', {'version': 2, 'models': [{'name': 'g08_time_spine',
            'time_spine': {'standard_granularity_column': 'date_day'},
            'columns': [{'name': 'date_day', 'granularity': 'day'}]}]})
        result = dbtRunner().invoke(['parse', '--no-partial-parse', '--project-dir', str(scratch),
            '--profiles-dir', str(scratch), '--target-path', str(scratch / 'target'),
            '--log-path', str(scratch / 'logs'), '--no-send-anonymous-usage-stats'])
        assert result.success, 'offline parse failed'
        dbt_manifest = json.loads((scratch / 'target/manifest.json').read_text())
        for spec in payload['specs']:
            node = dbt_manifest['nodes']['model.g08_offline.' + spec['semantic_model']['name']]
            assert node['raw_code'].strip() == spec['model_sql'].strip()
        manifest = parse_manifest_from_dbt_generated_manifest(
            manifest_json_string=(scratch / 'target/semantic_manifest.json').read_text())
        # libpq의 C 소켓 경로에 도달하기 전에도 DB 열기와 실행을 차단한다.
        db_attempts = []
        def forbid_db(*args, **kwargs):
            db_attempts.append('forbidden')
            raise RuntimeError('offline DB access forbidden')
        adapter = get_adapter_by_type('postgres')
        adapter.connections.open = forbid_db
        adapter.execute = forbid_db
        engine = MetricFlowEngine(semantic_manifest_lookup=SemanticManifestLookup(manifest),
            sql_client=AdapterBackedSqlClient(adapter))
        for spec in payload['specs']:
            request = MetricFlowQueryRequest.create(metric_names=[spec['metric']['name']],
                group_by_names=spec['group_by_names'])
            sql = engine.explain(request).sql_statement.without_descriptions.sql
            assert sql.lstrip().upper().startswith(('SELECT', 'WITH'))
            (scratch / (spec['metric']['name'] + '.sql')).write_text(sql)
            assert 'MAX(' in sql.upper()
            for column in spec['group_by_names'][1:]:
                assert column.split('__', 1)[1] in sql
            assert spec['semantic_model']['defaults']['agg_time_dimension'] in sql
            # explain은 미생성 dbt 관계를 참조한다. 원본 필터는 위 모델 정의에서 확인한다.
            assert spec['semantic_model']['name'] in sql
        assert not attempts, 'offline access attempted'
        assert not db_attempts, 'DB access attempted'
        print('G08_OFFLINE_OK=2;network_attempts=0;db_execution=0')
    ''')
    env = {"DBT_SEND_ANONYMOUS_USAGE_STATS": "false", "DO_NOT_TRACK": "1",
           "METRICFLOW_CLIENT_EMAIL": "anonymous", "NO_COLOR": "1", "TERM": "dumb",
           "PYTHONDONTWRITEBYTECODE": "1", "TMPDIR": str(tmp_path)}
    result = subprocess.run([sys.executable, "-I", "-B", "-c", worker, payload],
                            cwd=tmp_path, env=env, capture_output=True, text=True, timeout=25)
    (tmp_path / "compiler.stdout.log").write_text(result.stdout)
    (tmp_path / "compiler.stderr.log").write_text(result.stderr)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "G08_OFFLINE_OK=2;network_attempts=0;db_execution=0" in result.stdout
