{% macro stage2_mart_dates() -%}
    {% set session_context = stage2_session_context() %}
    -- 현재 후보의 세션 시작일과 검증된 처리일을 합친다.
    select date '{{ session_context.processed_date }}' as session_start_date
    union
    select session_start_date
    from {{ ref('fct_sessions') }}
{%- endmacro %}
