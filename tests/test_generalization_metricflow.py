"""프로젝트 생성과 직접 SQL 경계를 실제 DB 없이 검사한다."""
from pathlib import Path
import pytest
from generalization.catalog import build_catalog
from generalization.metricflow_adapter import generate_metricflow_project, direct_query


def sample():
    return build_catalog([dict(source_id='nasa_http',log_type='request',contract_version=1,
        marts=['daily_activity','action_ratio'])],{'nasa_http':dict(schema='published',
        date_from='1995-07-01',date_to='1995-07-31',tables=['daily_activity','action_ratio'],
        dimension_values={'action':['404']})})


def query(metric='action_ratio'):
    return dict(source_id='nasa_http',metric=metric,grain='day',
        dimension_filters={'action':'404'} if metric=='action_ratio' else {},
        **{'from':'1995-07-01','to':'1995-07-02'})


def test_semantic_generation_and_direct_query(tmp_path):
    import yaml
    c = sample()
    output = tmp_path/'semantic'
    result = generate_metricflow_project(c,output)
    semantic = yaml.safe_load((output/'models/semantic.yml').read_text())
    assert semantic['semantic_models']
    assert all(m['model'].startswith("ref('") for m in semantic['semantic_models'])
    assert len(semantic['metrics']) == 3
    assert any(m['name']=='nasa_http_action_ratio' for m in semantic['metrics'])
    assert result['files']
    q = direct_query(c,query())
    assert '"published"."action_ratio"' in q['sql']
    assert '"ratio" as value' in q['sql']
    assert q['params'] == ['1995-07-01','1995-07-02','nasa_http','404']
    assert '404' not in q['sql']
    assert len(q['query_hash']) == 64
    # 일자 경계를 보존하며 사전 계산 비율/distinct를 재합산하지 않는다.
    assert 'sum(' not in q['sql'].lower()
    with pytest.raises(FileExistsError):
        generate_metricflow_project(c,output)
    with pytest.raises(ValueError):
        direct_query(c,dict(query(),metric='ratio; drop table x'))


def test_actual_metricflow_offline_compile(tmp_path, monkeypatch):
    """실제 MF 컴파일만 확인하며 CLI 업데이트 확인/DB debug 경로는 금지한다."""
    import json
    import subprocess
    import yaml
    from generalization.metricflow_adapter import compile_metricflow_query
    root = Path('/home/skh/.hermes/profiles/ub370-ube0c/paseo-team/dev-lead/generalization-g3-slack-candidate')
    contracts = [yaml.safe_load(p.read_text()) for p in sorted((root/'sources').glob('*.yaml'))]
    catalog = build_catalog(contracts,json.loads((root/'g3-publications.json').read_text()))
    project = tmp_path/'semantic'
    generate_metricflow_project(catalog,project)
    original = subprocess.run
    invocations = []
    def guarded_run(args, **kwargs):
        # 설치 소스상 mf CLI는 업데이트 네트워크와 dbt debug를 실행하므로 금지한다.
        assert Path(args[0]).name != 'mf', 'network-prone MF CLI must not run'
        invocations.append(list(args))
        return original(args,**kwargs)
    monkeypatch.setattr(subprocess,'run',guarded_run)
    q = dict(source_id='rees46',metric='active_users',dimension_filters={},grain='day',
        **{'from':'2019-10-01','to':'2019-10-03'})
    options = dict(project_dir=project,
        profiles_dir='/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/g3-mf-profile-001',
        executable=root/'.venv/bin/mf')
    result = compile_metricflow_query(catalog,q,**options)
    assert result['compiler'] == 'actual_metricflow_engine_explain'
    assert result['sql'].lstrip().upper().startswith(('SELECT','WITH'))
    assert 'active_users' in result['sql'] and 'LIMIT 1001' in result['sql']
    assert result['network_attempts'] == 0
    assert len(invocations) == 1
    # 같은 접점의 필수 실패: 미등록 지표는 의존 런타임을 다시 실행하지 않는다.
    with pytest.raises(ValueError):
        compile_metricflow_query(catalog,dict(q,metric='unregistered'),**options)
    assert len(invocations) == 1
    (tmp_path/'actual-compile-result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2))


def test_actual_nasa_1995_compile_preserves_requested_dates(tmp_path):
    """NASA 1995 기간이 MF 기본 2000년 경계로 바뀌지 않아야 한다."""
    import json
    import yaml
    from generalization.metricflow_adapter import compile_metricflow_query
    root = Path('/home/skh/.hermes/profiles/ub370-ube0c/paseo-team/dev-lead/generalization-g3-slack-candidate')
    contracts = [yaml.safe_load(p.read_text()) for p in sorted((root/'sources').glob('*.yaml'))]
    catalog = build_catalog(contracts,json.loads((root/'g3-publications.json').read_text()))
    project = tmp_path/'semantic'
    generate_metricflow_project(catalog,project)
    result = compile_metricflow_query(catalog,dict(source_id='nasa_http',metric='event_count',
        dimension_filters={},grain='day',**{'from':'1995-07-01','to':'1995-07-07'}),
        project_dir=project,
        profiles_dir='/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/g3-mf-profile-001',
        executable=root/'.venv/bin/mf')
    (tmp_path/'nasa-compile-result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2))
    assert '1995-07-01' in result['sql']
    assert '1995-07-07' in result['sql']
    assert '2000-01-01' not in result['sql']
    assert result['network_attempts'] == 0
    assert result['compiler'] == 'actual_metricflow_engine_explain'
