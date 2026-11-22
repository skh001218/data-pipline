{% materialization stage2_fixture_table, adapter='postgres' %}
    {# 신규 팩트 테이블만 생성한다. 같은 이름의 객체가 있으면 생성이 실패한다. #}
    {% set target_relation = this.incorporate(type='table') %}
    {% call statement('main') %}
        create table {{ target_relation }} as
        {{ sql }}
    {% endcall %}
    {% do adapter.commit() %}
    {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}
