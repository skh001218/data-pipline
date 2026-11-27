"""새 물리 연결과 고정 필터만 실제 오프라인 컴파일로 검증한다."""

import json
from pathlib import Path
import subprocess
import sys
import textwrap
import tempfile

import pytest

from generalization.pattern_daily_binding import build_spec


@pytest.mark.parametrize("field", ["database", "schema"])
@pytest.mark.parametrize("invalid", ["", "bad-name", "a.b", "a'", "a\n", "1bad", "한글", "a" * 64, None])
def test_physical_target_identifier_rejected(field, invalid):
    # 오류에는 입력 원문을 노출하지 않는다.
    kwargs = {"database": "SyntheticDB", "schema": "synthetic_marts", field: invalid}
    with pytest.raises(ValueError, match="^DB와 스키마는"):
        build_spec("top_objects", **kwargs)


@pytest.fixture
def physical_scratch():
    # 소유 경로 아래의 임시 산출물은 검증 후 정리한다.
    with tempfile.TemporaryDirectory(prefix="tmp-physical-", dir=Path.cwd()) as directory:
        yield Path(directory)


def test_physical_target_and_fixed_filters_actual_explain(physical_scratch):
    tmp_path = physical_scratch
    # 모든 생성 파일은 소유 작업 디렉터리 내부의 합성 임시 경로에만 쓴다.
    assert tmp_path.is_relative_to(Path.cwd())
    specs = [build_spec(name, database="SyntheticDB", schema="synthetic_marts")
             for name in ("top_objects", "ordered_funnel")]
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
        write('dbt_project.yml', dict(name='g08_physical_offline', version='1.0.0',
              profile='g08_physical_offline', **{'config-version': 2, 'model-paths': ['models'],
              'flags': {'send_anonymous_usage_stats': False}}))
        target = payload['specs'][0]['dbt_target']
        # 합성 프로필이며 기존 사용자 프로필/비밀값은 읽지 않는다.
        write('profiles.yml', {'g08_physical_offline': {'target': 'offline', 'outputs': {'offline': {
            'type': 'postgres', 'host': '127.0.0.1', 'port': 1, 'user': 'offline',
            'password': 'offline', 'dbname': target['database'], 'schema': target['schema'], 'threads': 1}}}})
        for spec in payload['specs']:
            (models / (spec['semantic_model']['name'] + '.sql')).write_text(spec['model_sql'])
        write('models/semantic.yml', {'version': 2,
            'semantic_models': [s['semantic_model'] for s in payload['specs']],
            'metrics': [s['metric'] for s in payload['specs']]})
        # 파서용 빈 시간 축: 날짜를 발명하거나 쿼리 범위를 추가하지 않는다.
        (models / 'g08_time_spine.sql').write_text('select cast(null as date) as date_day where false')
        write('models/spine.yml', {'version': 2, 'models': [{'name': 'g08_time_spine',
            'time_spine': {'standard_granularity_column': 'date_day'},
            'columns': [{'name': 'date_day', 'granularity': 'day'}]}]})
        result = dbtRunner().invoke(['parse', '--no-partial-parse', '--project-dir', str(scratch),
            '--profiles-dir', str(scratch), '--target-path', str(scratch / 'target'),
            '--log-path', str(scratch / 'logs'), '--no-send-anonymous-usage-stats'])
        assert result.success, 'offline parse failed'
        dbt_manifest = json.loads((scratch / 'target/manifest.json').read_text())
        manifest = parse_manifest_from_dbt_generated_manifest(
            manifest_json_string=(scratch / 'target/semantic_manifest.json').read_text())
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
            model = spec['semantic_model']['name']
            node = dbt_manifest['nodes']['model.g08_physical_offline.' + model]
            expected_alias = {'g08_top_objects': 'top_objects',
                              'g08_ordered_funnel': 'mart_funnel_ordered'}[model]
            assert (node['database'], node['schema'], node['alias']) == (
                'SyntheticDB', 'synthetic_marts', expected_alias)
            assert node['relation_name'] == spec['physical_relation']
            # where_constraints를 전달하지 않아도 metric에 묶인 범위가 컴파일되어야 한다.
            request = MetricFlowQueryRequest.create(metric_names=[spec['metric']['name']],
                group_by_names=spec['group_by_names'])
            sql = engine.explain(request).sql_statement.without_descriptions.sql
            assert spec['physical_relation'] in sql
            assert "WHERE " + model + "__data_origin = 'real'" in sql
            if model == 'g08_top_objects':
                assert "AND " + model + "__source_id = 'nasa_http'" in sql
                expected_groups = ('metric_time__day', 'g08_top_objects__object_id')
            else:
                assert "AND " + model + "__session_scope = 'final'" in sql
                expected_groups = ('metric_time__day', 'g08_ordered_funnel__category_key',
                                   'g08_ordered_funnel__category_id_missing')
                assert 'purchase_reach' in sql
            assert tuple(spec['group_by_names']) == expected_groups
            assert all(name in sql for name in expected_groups)
            assert "DATE_TRUNC('day'," in sql
            assert all("DATE_TRUNC('" + grain + "'," not in sql
                       for grain in ('week', 'month', 'quarter', 'year'))
            assert spec['date_column'] in sql
            assert spec['time_constraint_start'] is None and spec['time_constraint_end'] is None
            assert 'g08_time_spine' not in sql
            assert not __import__('re').search(r"\\b[0-9]{4}-[0-9]{2}-[0-9]{2}\\b", sql)
            (scratch / (model + '.compiled.sql')).write_text(sql)
        assert not attempts and not db_attempts
        print('PHYSICAL_OFFLINE_OK=2;network_attempts=0;db_execution=0')
    ''')
    env = {"DBT_SEND_ANONYMOUS_USAGE_STATS": "false", "DO_NOT_TRACK": "1",
           "METRICFLOW_CLIENT_EMAIL": "anonymous", "NO_COLOR": "1", "TERM": "dumb",
           "PYTHONDONTWRITEBYTECODE": "1", "TMPDIR": str(tmp_path), "HOME": str(tmp_path)}
    result = subprocess.run([sys.executable, "-I", "-B", "-c", worker,
                             json.dumps({"scratch": str(tmp_path), "specs": specs})],
                            cwd=tmp_path, env=env, capture_output=True, text=True, timeout=40)
    assert result.returncode == 0, result.stdout + result.stderr
    assert 'PHYSICAL_OFFLINE_OK=2;network_attempts=0;db_execution=0' in result.stdout

    # 컴파일러 출력의 실제 SELECT 순서를 기존 비교기와 연결한다.
    from sqlglot import parse_one
    from generalization.pattern_compare import comparison_sql
    for spec in specs:
        model = spec['semantic_model']['name']
        statement = (tmp_path / (model + '.compiled.sql')).read_text()
        expected_shape = [*spec['group_by_names'], spec['metric']['name']]
        assert [col.alias_or_name for col in parse_one(statement, read='postgres').expressions] == expected_shape
        comparison = comparison_sql(statement, statement, len(spec['group_by_names']))
        assert len(parse_one(comparison, read='postgres').expressions) == 6
