{% macro generate_schema_name(custom_schema_name, node) -%}
    {# 명시한 run과 fixture 전용 입출력 이름을 parse 단계에서 확인한다. #}
    {% set run_id = var('stage2_run_id') %}
    {% if run_id is not string or not run_id.strip() or '\x00' in run_id %}
        {% do exceptions.raise_compiler_error('stage2_run_id를 지정해야 합니다.') %}
    {% endif %}
    {% for key, value in [
        ('stage2_source_schema', var('stage2_source_schema')),
        ('stage2_source_table', var('stage2_source_table')),
        ('stage2_target_schema', target.schema)
    ] %}
        {% if value is not string or not value or value != value.strip()
              or '\x00' in value or value.encode('utf-8') | length > 63 %}
            {% do exceptions.raise_compiler_error(key ~ '에 유효한 이름을 지정해야 합니다.') %}
        {% endif %}
        {% if key != 'stage2_source_table' and (not value.startswith('t2_') or value == 't2_') %}
            {% do exceptions.raise_compiler_error(key ~ '는 t2_<식별자> fixture 스키마여야 합니다.') %}
        {% endif %}
    {% endfor %}
    {{ return(target.schema) }}
{%- endmacro %}
