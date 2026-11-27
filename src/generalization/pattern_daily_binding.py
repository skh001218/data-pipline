"""일별 두 패턴의 물리 관계 연결. parse/explain 전용이며 게시하지 않는다."""

import re

from generalization.pattern_registry import get_metricflow_spec, get_pattern


_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}", re.ASCII)


def build_spec(pattern_id, *, database, schema):
    """원래 전체 그레인에서만 사용하는 독립 정의를 반환한다.

    dbt_target의 schema를 parse용 프로필의 schema로 지정해야 한다.
    dbt의 기본 사용자 스키마 접미사 규칙을 피하려고 config(schema=...)는
    사용하지 않는다. database와 alias는 모델 설정으로 정확하게 고정한다.
    model_sql은 이미 존재하는 동일 물리 관계를 가리키므로 실행/게시 금지다.
    날짜 범위는 만들지 않으며 일별 이외의 집계는 지원하지 않는다.
    """
    for value in (database, schema):
        if type(value) is not str or _IDENTIFIER.fullmatch(value) is None:
            raise ValueError("DB와 스키마는 63자 이하의 고정 PostgreSQL 식별자여야 합니다")
    if type(pattern_id) is not str or pattern_id not in ("top_objects", "ordered_funnel"):
        raise ValueError("지원하지 않는 일별 패턴입니다")
    descriptor = get_pattern(pattern_id)
    spec = get_metricflow_spec(pattern_id)
    model = spec["semantic_model"]["name"]
    target = f'"{database}"."{schema}"."{descriptor.relation}"'
    # 원래 모델 SELECT도 필터 열을 포함하여 MetricFlow 차원과 일치시킨다.
    columns = (*descriptor.grain_columns, descriptor.value_column,
               *(column for column, _ in descriptor.fixed_filters))
    selected = ", ".join(f'"{column}"' for column in columns)
    filters = " AND ".join(f'"{column}" = \'{value}\''
                           for column, value in descriptor.fixed_filters)
    spec["model_sql"] = (
        "{{ config(database='" + database + "', alias='" + descriptor.relation + "') }}\n"
        # parse에서는 건너뛰고 dbt 실행에서는 즉시 거부해 물리 마트를 덮어쓰지 않는다.
        "{% if execute %}{{ exceptions.raise_compiler_error('G08 parse-only model') }}{% endif %}\n"
        f"SELECT {selected}\nFROM {target}\nWHERE {filters}\n"
    )
    # explain은 모델 본문을 인라인하지 않는다. 따라서 metric 자체에 범위를 묶는다.
    for column, _ in descriptor.fixed_filters:
        spec["semantic_model"]["dimensions"].append({"name": column, "type": "categorical"})
    where = tuple("{{ Dimension('" + model + "__" + column + "') }} = '" + value + "'"
                  for column, value in descriptor.fixed_filters)
    spec["metric"]["filter"] = " AND ".join(where)
    spec.update({
        "dbt_target": {"database": database, "schema": schema},
        "physical_relation": target,
        "where_constraints": where,
        "date_column": descriptor.date_column,
        "date_scope": descriptor.date_scope,
        "time_constraint_start": None,
        "time_constraint_end": None,
        "parse_only": True,
    })
    return spec
