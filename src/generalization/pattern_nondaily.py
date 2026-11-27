"""비일별 원래 그레인의 오프라인 정의. 실행·게시·세션 마트 생성은 하지 않는다."""

import re

from generalization.pattern_registry import get_pattern


_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}", re.ASCII)


def build_spec(pattern_id, *, database, schema):
    """고정 물리 별칭과 컴파일용 필터를 반환하며 날짜는 호출자가 공급한다.

    customer_summary는 현재 컴파일러와 비호환인 진단용 정의만 반환한다.
    compiler_compatible이 False이면 컴파일/실행 대상으로 사용하면 안 된다.
    model_sql은 dbt parse 전용이다. 같은 물리 관계를 참조하므로 실행하거나
    materialize하면 안 된다. 실제 컴파일은 ref의 물리 별칭과 metric filter로
    원본 마트를 직접 읽는다. NASA 관계의 존재 및 UTC 열 계약은 별도 검증이다.
    """
    if type(pattern_id) is not str or pattern_id not in ("session_summary", "customer_summary"):
        raise ValueError("지원하지 않는 비일별 패턴입니다")
    for value in (database, schema):
        if type(value) is not str or _IDENTIFIER.fullmatch(value) is None:
            raise ValueError("database/schema는 63자 이하 고정 PostgreSQL 식별자여야 합니다")
    descriptor = get_pattern(pattern_id)
    name = "g08_" + pattern_id
    measure = name + "_value"
    key = descriptor.grain_columns[0]
    columns = [key, descriptor.value_column, "data_origin", "source_id"]
    if descriptor.date_column:
        columns.append(descriptor.date_column)
    target = ".".join('"' + value + '"' for value in (database, schema, descriptor.relation))
    predicates = " AND ".join(f'"{column}" = \'{value}\'' for column, value in descriptor.fixed_filters)
    # 모델 본문의 필터만으로는 explain에 전파되지 않아 metric filter에도 고정한다.
    metric_filter = " AND ".join(
        "{{ Dimension('" + name + "__" + column + "') }} = '" + value + "'"
        for column, value in descriptor.fixed_filters
    )
    dimensions = [{"name": column, "type": "categorical"}
                  for column in (key, "data_origin", "source_id")]
    semantic_model = {
        "name": name, "model": f"ref('{name}')",
        "entities": [{"name": name, "type": "primary", "expr": key}],
        "dimensions": dimensions,
        "measures": [{"name": measure, "expr": descriptor.value_column, "agg": "max"}],
    }
    if descriptor.date_column:
        semantic_model["defaults"] = {"agg_time_dimension": descriptor.date_column}
        dimensions.append({"name": descriptor.date_column, "type": "time",
                           "type_params": {"time_granularity": "second"}})
    # 사용자 입력은 위의 고정 식별자 문법을 통과한 DB/schema뿐이다.
    config = "{{ config(database='" + database + "', schema='" + schema + "', alias='" + descriptor.relation + "') }}"
    spec = {
        # 물리 별칭으로 dbt run을 실행하면 원본 마트와 충돌하므로 파싱만 허용한다.
        "model_sql": config + "\n{% if execute %}{{ exceptions.raise_compiler_error('G08 parse-only model') }}{% endif %}\nSELECT "
                     + ', '.join('"' + c + '"' for c in columns)
                     + '\nFROM ' + target + '\nWHERE ' + predicates + '\n',
        "semantic_model": semantic_model,
        "metric": {"name": name, "label": name, "type": "simple", "filter": metric_filter,
                   "type_params": {"measure": measure}},
        "group_by_names": (name + "__" + key,),
        "physical_target": target,
        "where_constraints": (),
        "time_filter": None,
        "parse_only": True,
        "dbt_project_config": {"quoting": {"database": True, "schema": True, "identifier": True}},
        "compiler_compatible": pattern_id == "session_summary",
        "limitation": (
            "프로젝트 time spine 메타데이터가 필요하며 실제 NASA 세션 마트 존재·동등성은 미검증입니다"
            if pattern_id == "session_summary" else
            "현재 dbt/MetricFlow는 agg_time_dimension 없는 measure를 거부합니다. "
            "가짜 시간·spine·그룹 없이 customer_summary 컴파일은 비호환입니다"
        ),
        # dbt 기본 schema 접두사 규칙을 그대로 쓰면 요청한 물리 대상과 달라진다.
        # 호출자는 이 parse 전용 macro를 격리 프로젝트에 함께 제공해야 한다.
        "dbt_macros": {"generate_schema_name.sql":
            "{% macro generate_schema_name(custom_schema_name, node) %}"
            "{{ custom_schema_name if custom_schema_name else target.schema }}{% endmacro %}"},
    }
    if descriptor.date_column:
        # UTC 시작 시각의 반개구간만 선택하여 이벤트를 자르지 않고 전체 세션 값을 유지한다.
        # 호출자가 UTC 시작일을 명시해야 하며 기본 날짜는 없다. 경계 폭은 항상 하루다.
        dimension = "{{ TimeDimension('" + name + "__session_start_utc', 'second') }}"
        spec["time_filter"] = {
            "required": True, "scope": "utc_session_start_day", "timezone": "UTC",
            "column": "session_start_utc", "parameter": "session_start_day", "parameter_format": "YYYY-MM-DD",
            "bounds": "UTC 자정부터 다음 UTC 자정 미만",
            "where_template": dimension + " >= CAST('{session_start_day}' AS TIMESTAMP) AND "
                              + dimension + " < CAST('{session_start_day}' AS TIMESTAMP) + INTERVAL '1 day'",
        }
        spec["where_constraints"] = (spec["time_filter"]["where_template"],)
    return spec
