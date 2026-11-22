{% macro generate_schema_name(custom_schema_name, node) -%}
    {# 실습 프로필의 검증된 스키마만 반환한다. #}
    {% for name, value in [
        ('stage2_source_schema', var('stage2_source_schema')),
        ('stage2_source_table', var('stage2_source_table')),
        ('stage2_target_schema', target.schema)
    ] %}
        {% if value is not string or not value or value != value.strip()
              or '\x00' in value or value.encode('utf-8') | length > 63 %}
            {% do exceptions.raise_compiler_error(name ~ '에 유효한 이름을 지정해야 합니다.') %}
        {% endif %}
        {% if name != 'stage2_source_table' and (not value.startswith('t2_') or value == 't2_') %}
            {% do exceptions.raise_compiler_error(name ~ '는 t2_<식별자> fixture 스키마여야 합니다.') %}
        {% endif %}
    {% endfor %}
    {{ return(target.schema) }}
{%- endmacro %}


{% macro postgres__get_drop_sql(relation) -%}
    {# 두 번째 B 빌드가 만든 정확한 백업만 의존성까지 확인하며 정리한다. #}
    {% if relation.database != target.database or relation.schema != target.schema
          or not target.schema.startswith('t2_') or not relation.is_table
          or relation.identifier != 'dim_product_scd2_b__dbt_backup' %}
        {% do exceptions.raise_compiler_error('예상하지 않은 dbt 관계를 보존합니다.') %}
    {% endif %}
    drop table if exists {{ relation.render() }} restrict
{%- endmacro %}
