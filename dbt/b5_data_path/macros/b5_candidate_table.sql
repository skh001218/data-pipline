{% materialization b5_candidate_table, adapter='postgres' -%}
    {% set run_id = var('b5_silver_run') %}
    {% if var('b5_convergence', false) %}
        {% if this.schema != 't2_b5_data_convergence' or this.identifier != 'daily_' ~ run_id %}
            {% do exceptions.raise_compiler_error('B5 convergence relation must match the Silver run') %}
        {% endif %}
    {% elif this.schema != 't2_b5_data_' ~ run_id %}
        {% do exceptions.raise_compiler_error('B5 candidate schema must match the Silver run') %}
    {% endif %}
    {% call statement('check_silver_run', fetch_result=true) %}
        select count(*) from {{ source('silver', 'b5_data_path_runs') }}
        where run_id = '{{ run_id }}'
    {% endcall %}
    {% if load_result('check_silver_run')['data'][0][0] != 1 %}
        {% do exceptions.raise_compiler_error('Unknown B5 Silver run') %}
    {% endif %}
    {% set relation = this.incorporate(type='table') %}
    {% call statement('main') %}
        create table {{ relation }} as
        {{ sql }}
    {% endcall %}
    {% do adapter.commit() %}
    {{ return({'relations': [relation]}) }}
{% endmaterialization %}
