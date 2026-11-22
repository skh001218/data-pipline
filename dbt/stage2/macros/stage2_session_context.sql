{% macro stage2_session_context() -%}
    {# 두 필수 UTC 날짜를 달력 날짜로 검증하고 SQL용 ISO 문자열만 반환한다. #}
    {% set dates = {} %}
    {% for key, variable in [
        ('processed_date', 'stage2_processed_date'),
        ('range_end_date', 'stage2_range_end_date')
    ] %}
        {% set value = var(variable) %}
        {% if value is not string or not modules.re.fullmatch('[0-9]{4}-[0-9]{2}-[0-9]{2}', value) %}
            {% do exceptions.raise_compiler_error(variable ~ '에 YYYY-MM-DD 날짜를 지정해야 합니다.') %}
        {% endif %}
        {% do dates.update({key: modules.datetime.date.fromisoformat(value).isoformat()}) %}
    {% endfor %}
    {% if dates.processed_date > dates.range_end_date %}
        {% do exceptions.raise_compiler_error('stage2_processed_date는 stage2_range_end_date 이하여야 합니다.') %}
    {% endif %}
    {{ return(dates) }}
{%- endmacro %}
