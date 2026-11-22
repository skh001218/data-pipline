{% macro stage2_nullable(expression) -%}
    {# 빈 문자열과 탭·개행 등 공백만 있는 값을 NULL로 바꾸고, NULL과 정상 원문은 그대로 둔다. #}
    case when ({{ expression }}) ~ '^[[:space:]]*$' then null else {{ expression }} end
{%- endmacro %}
