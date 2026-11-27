"""고정 게시 마트를 실제 dbt semantic model로 연결한다. DB 실행은 부모 책임이다."""
import hashlib
import json
from pathlib import Path

from .catalog import SPECS, identifier, validate_query


def _mapping(catalog, query):
    q = validate_query(catalog, query)
    sid, mid = q['source_id'], q['metric']
    source = catalog['sources'][sid]
    schema = identifier(source['schema'])
    table, day, column, _, _, dims = SPECS[sid][1][mid]
    return q, schema, table, day, column, dims


def _hash(query, sql, params):
    return hashlib.sha256(json.dumps(dict(query=query,sql=sql,params=params),
        sort_keys=True,ensure_ascii=False,separators=(',',':')).encode()).hexdigest()


def direct_query(catalog, query):
    """직접 대조용 일별 SELECT. 값은 파라미터, 식별자는 고정 매핑만 쓴다."""
    q,schema,table,day,column,dims = _mapping(catalog,query)
    sql = (f'SELECT "{day}" as event_date, "{column}" as value\n'
           f'FROM "{schema}"."{table}"\n'
           f'WHERE "{day}" >= %s AND "{day}" <= %s AND data_origin = \'real\'')
    params = [q['from'],q['to']]
    if q['source_id'] == 'rees46':
        sql += " AND session_scope = 'final'"
    else:
        sql += ' AND source_id = %s'
        params.append(q['source_id'])
    for dim in dims:
        sql += f' AND "{dim}" = %s'
        params.append(q['dimension_filters'][dim])
    sql += f'\nORDER BY "{day}" LIMIT 1000'
    return dict(sql=sql,params=params,query_hash=_hash(q,sql,params),query=q)


def generate_metricflow_project(catalog, output_dir, *, database='elp', profile_name='g3_metrics'):
    """새 경로에 실제 dbt ref·semantic YAML을 생성하며 실행/접속하지 않는다."""
    # 외부 라이브러리는 호출 때만 가져온다. import 자체는 환경을 읽지 않는다.
    import yaml

    database,profile_name = identifier(database),identifier(profile_name)
    output = Path(output_dir)
    if output.exists() or output.is_symlink():
        raise FileExistsError('기존 semantic 출력은 덮어쓸 수 없습니다')
    files = {}
    semantic_models, metrics, sources = [], [], []
    for sid,source in sorted(catalog['sources'].items()):
        if sid not in SPECS:
            raise ValueError('고정 매핑 없는 소스')
        schema = identifier(source['schema'])
        tables = {}
        for mid in source['metrics']:
            if mid not in SPECS[sid][1]:
                raise ValueError('고정 매핑 없는 지표')
            table,day,column,_,_,dims = SPECS[sid][1][mid]
            tables.setdefault(table,[]).append((mid,column,dims))
        sources.append(dict(name=sid,database=database,schema=schema,
            tables=[dict(name=t) for t in sorted(tables)]))
        for table, items in sorted(tables.items()):
            model = f'{sid}_{table}'
            day = SPECS[sid][1][items[0][0]][1]
            dims = sorted({d for _,_,ds in items for d in ds})
            columns = sorted({col for _,col,_ in items})
            select = ', '.join([f'"{day}" as event_date', *[f'"{d}"' for d in dims], *[f'"{col}"' for col in columns]])
            where = "data_origin = 'real'"
            if sid == 'rees46':
                where += " AND session_scope = 'final'"
            else:
                where += f" AND source_id = '{sid}'"
            files[f'models/{model}.sql'] = (
                '-- 게시된 일별 그레인을 보존하고 다른 상태/소스를 제외한다.\n'
                "{{ config(materialized='view') }}\n"
                f"select {select}\nfrom {{{{ source('{sid}', '{table}') }}}}\nwhere {where}\n")
            entity_expr = "cast(event_date as text)"
            if dims:
                entity_expr = "concat(cast(event_date as text), '|', action)"
            measures = []
            for mid,column,_ in items:
                name = f'{sid}_{mid}'
                # 일별 유일행에서 max는 원래 값이다. 상위 기간 질의는 API에서 거부한다.
                measures.append(dict(name=name+'_value',expr=column,agg='max'))
                metrics.append(dict(name=name,label=sid+' '+source['metrics'][mid]['label'],
                    description=source['metrics'][mid]['description'],type='simple',
                    type_params=dict(measure=name+'_value')))
            semantic_models.append(dict(name=model,model=f"ref('{model}')",
                defaults=dict(agg_time_dimension='event_date'),
                entities=[dict(name=model,type='primary',expr=entity_expr)],
                dimensions=[dict(name='event_date',type='time',type_params=dict(time_granularity='day')),
                    *[dict(name=d,type='categorical') for d in dims]],measures=measures))
    if not metrics:
        raise ValueError('게시된 지표가 없습니다')
    # 실제 dbt 1.11 semantic 검증에 필요한 day time spine을 선언한다.
    files['models/g3_time_spine.sql'] = (
        "{{ config(materialized='view') }}\n"
        "select day::date as date_day from generate_series(\n"
        "  date '1900-01-01', date '2100-12-31', interval '1 day') as day\n")
    files['models/g3_time_spine.yml'] = yaml.safe_dump(dict(version=2,models=[dict(
        name='g3_time_spine',time_spine=dict(standard_granularity_column='date_day'),
        columns=[dict(name='date_day',granularity='day')])]),sort_keys=False)
    files['models/semantic.yml'] = yaml.safe_dump(dict(version=2,
        semantic_models=semantic_models,metrics=metrics),allow_unicode=True,sort_keys=False)
    files['models/sources.yml'] = yaml.safe_dump(dict(version=2,sources=sources),sort_keys=False)
    files['dbt_project.yml'] = yaml.safe_dump(dict(name='g3_metrics',version='1.0.0',
        **{'config-version':2,'profile':profile_name,'model-paths':['models'],
           'flags':{'send_anonymous_usage_stats':False}}),sort_keys=False)
    result = dict(files=sorted(files),metric_count=len(metrics),
        data_origin='local',definition_kind='dbt_metricflow_semantic_models',
        scope='day only; no DB execution')
    # 출력 경합도 덮어쓰지 않으며 입력 검증 뒤에만 새 경로를 만든다.
    output.mkdir(parents=True,exist_ok=False)
    for name,content in files.items():
        target = output/name
        target.parent.mkdir(parents=True,exist_ok=True)
        with target.open('x',encoding='utf-8') as handle:
            handle.write(content)
    return result



# CLI는 업데이트 HTTP와 dbt debug를 호출하므로 실제 라이브러리 explain API를 사용한다.
# 실행은 주입된 MF와 같은 환경의 Python에 격리한다. DB/HTTP 호출은 audit 단계에서 막는다.
_OFFLINE_WORKER = r"""
import sys,json
from pathlib import Path
network_attempts = []
def guard(event,args):
    if event in ('socket.connect','socket.connect_ex','socket.getaddrinfo','urllib.Request'):
        network_attempts.append(event)
        raise RuntimeError('G3 offline compile forbids network/DB access')
sys.addaudithook(guard)
from datetime import datetime,time
from dbt.cli.main import dbtRunner
from dbt.adapters.factory import get_adapter_by_type
from dbt_metricflow.cli.dbt_connectors.adapter_backed_client import AdapterBackedSqlClient
from metricflow.engine.metricflow_engine import MetricFlowEngine,MetricFlowQueryRequest
from metricflow_semantics.model.dbt_manifest_parser import parse_manifest_from_dbt_generated_manifest
from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
from metricflow_semantics.filters.time_constraint import TimeRangeConstraint
payload=json.loads(sys.argv[1])
project,profiles,scratch=payload['project'],payload['profiles'],Path(payload['scratch'])
parsed=dbtRunner().invoke(['parse','--no-partial-parse','--project-dir',project,
    '--profiles-dir',profiles,'--target-path',str(scratch/'target'),
    '--log-path',str(scratch/'logs'),'--no-send-anonymous-usage-stats'])
if not parsed.success:
    raise RuntimeError('offline dbt parse failed')
manifest=parse_manifest_from_dbt_generated_manifest(
    manifest_json_string=(scratch/'target/semantic_manifest.json').read_text())
engine=MetricFlowEngine(semantic_manifest_lookup=SemanticManifestLookup(manifest),
    sql_client=AdapterBackedSqlClient(get_adapter_by_type('postgres')))
q=payload['query']
start=datetime.combine(datetime.fromisoformat(q['from']).date(),time.min)
end=datetime.combine(datetime.fromisoformat(q['to']).date(),time.max)
where=list(payload['where'])
# 기본 기간 인자는 MF가 2000년으로 clamp한다. 역사 데이터는 공개 날짜 필터로 보존한다.
# day만 허용한 검증 ISO 날짜이며 SQL 후처리·패키지/private 전역 변경은 하지 않는다.
if start < TimeRangeConstraint.ALL_TIME_BEGIN():
    where.append("{{ TimeDimension('metric_time', 'day') }} BETWEEN '"+
        q['from']+"' AND '"+q['to']+"'")
    start=end=None
request=MetricFlowQueryRequest.create(metric_names=[q['source_id']+'_'+q['metric']],
    group_by_names=['metric_time__day'],order_by_names=['metric_time__day'],limit=1001,
    time_constraint_start=start,time_constraint_end=end,
    where_constraints=where or None)
compiled=engine.explain(request)
sql=compiled.sql_statement.without_descriptions.sql
if network_attempts:
    raise RuntimeError('unexpected offline access attempt')
print('G3_MF_COMPILED='+json.dumps(dict(sql=sql,network_attempts=len(network_attempts))))
"""


def compile_metricflow_query(catalog, query, *, project_dir, profiles_dir, executable):
    """실제 dbt parse·MetricFlowEngine.explain으로 PostgreSQL SELECT만 생성한다.

    MF CLI의 updater/debug는 실행하지 않는다. 주입된 MF와 같은 bin의 Python에서
    같은 dbt 패키지 API를 호출하며 로그·manifest는 부모 profiles scratch에 쓴다.
    실제 PostgreSQL 연결/결과가 아니며 executor·게시·대조는 부모 책임이다.
    """
    import subprocess
    import tempfile

    q,_,table,_,_,dims = _mapping(catalog,query)
    project,profiles = Path(project_dir).resolve(),Path(profiles_dir).resolve()
    mf = Path(executable)
    if not mf.is_absolute() or not mf.is_file() or not (mf.parent/'dbt').is_file():
        raise ValueError('부모가 주입한 MF/dbt 절대경로가 필요합니다')
    python = mf.parent/'python'
    if not python.is_file() or not (project/'dbt_project.yml').is_file() or not (profiles/'profiles.yml').is_file():
        raise ValueError('동일 환경 Python·생성 프로젝트·부모 프로필이 필요합니다')
    scratch = Path(tempfile.mkdtemp(prefix='g3-a-mf-',dir=profiles))
    runtime_env = {'DBT_PROJECT_DIR':str(project),'DBT_PROFILES_DIR':str(profiles),
        'DBT_SEND_ANONYMOUS_USAGE_STATS':'false','DO_NOT_TRACK':'1',
        'METRICFLOW_CLIENT_EMAIL':'anonymous','NO_COLOR':'1','TERM':'dumb',
        'PYTHONDONTWRITEBYTECODE':'1','TMPDIR':str(scratch),
        'DBT_LOG_PATH':str(scratch/'logs'),'DBT_TARGET_PATH':str(scratch/'target')}
    where = []
    for dim in dims:
        entity = f"{q['source_id']}_{table}"
        value = q['dimension_filters'][dim]
        where.append(f"{{{{ Dimension('{entity}__{dim}') }}}} = '{value}'")
    payload = dict(project=str(project),profiles=str(profiles),scratch=str(scratch),query=q,where=where)
    try:
        result = subprocess.run([str(python),'-I','-B','-c',_OFFLINE_WORKER,json.dumps(payload)],
            cwd=project,env=runtime_env,capture_output=True,text=True,timeout=10,check=False)
    except (OSError,subprocess.TimeoutExpired):
        raise RuntimeError('MetricFlow offline compile 실행 실패 또는 10초 초과') from None
    # 실패 진단은 부모 소유 scratch에만 남기며 사용자 오류에는 접속정보를 싣지 않는다.
    (scratch/'stdout.log').write_text(result.stdout,encoding='utf-8')
    (scratch/'stderr.log').write_text(result.stderr,encoding='utf-8')
    if result.returncode:
        raise RuntimeError(f'MetricFlow offline compile 실패; 로컬 scratch 확인: {scratch}')
    records = [line.removeprefix('G3_MF_COMPILED=') for line in result.stdout.splitlines()
        if line.startswith('G3_MF_COMPILED=')]
    if len(records) != 1:
        raise RuntimeError('MF 실제 explain 결과를 찾지 못했습니다')
    compiled = json.loads(records[0])
    sql = compiled['sql'].strip()
    if not sql.upper().startswith(('SELECT','WITH')):
        raise RuntimeError('MF 실제 explain 결과가 SELECT가 아닙니다')
    return dict(sql=sql,params=[],query_hash=_hash(q,sql,[]),query=q,
        compiler='actual_metricflow_engine_explain',compile_only=True,
        network_attempts=compiled['network_attempts'],diagnostics_dir=str(scratch))
