{% materialization stage2_fixture_table, adapter='postgres' %}
    {# 호출부가 소유권과 OID를 확인한 작업 스키마만 사용한다. 기존 fixture 이름 규칙을 유지한다. #}
    {% set work_schema = this.schema %}
    {% if work_schema is not string or not work_schema or work_schema != work_schema.strip()
          or '\x00' in work_schema or work_schema.encode('utf-8') | length > 63
          or not work_schema.startswith('t2_') or work_schema == 't2_' %}
        {% do exceptions.raise_compiler_error('CTAS와 ANALYZE에는 t2_<식별자> 작업 스키마가 필요합니다.') %}
    {% endif %}
    {# 신규 팩트 테이블만 생성한다. 같은 이름의 객체가 있으면 생성이 실패한다. #}
    {% set target_relation = this.incorporate(type='table') %}
    {% call statement('main') %}
        create table {{ target_relation }} as
        {{ sql }}
    {% endcall %}
    {# 바로 위 CTAS가 성공한 동일 관계만 분석한다. 실패하면 커밋하지 않는다. #}
    {% call statement('analyze') %}
        analyze {{ target_relation }}
    {% endcall %}
    {% do adapter.commit() %}
    {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}
