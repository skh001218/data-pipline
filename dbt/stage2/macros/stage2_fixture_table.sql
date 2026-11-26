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
    {% set guarded_funnel = model.name == 'mart_funnel_ordered'
        and var('stage3_ordered_funnel_execution', false) is sameas true %}
    {% if guarded_funnel %}
        {# 트랜잭션 시작 전에 세션의 실제 값을 보존하며 기본 설정은 변경하지 않는다. #}
        {% call statement('stage3_settings_before', fetch_result=true, auto_begin=false) %}
            select current_setting('max_parallel_workers_per_gather'),
                   current_setting('enable_nestloop'), current_setting('statement_timeout')
        {% endcall %}
        {% set previous_settings = load_result('stage3_settings_before')['data'][0] %}
        {# dbt가 여는 CTAS 트랜잭션 안에서만 실행 설정을 적용한다. #}
        {% call statement('stage3_settings_local', auto_begin=true) %}
            set local max_parallel_workers_per_gather = 0;
            set local enable_nestloop = off;
            set local statement_timeout = '960000ms';
        {% endcall %}
        {% call statement('stage3_settings_effective', fetch_result=true) %}
            select current_setting('max_parallel_workers_per_gather'),
                   current_setting('enable_nestloop'),
                   current_setting('statement_timeout')::interval = interval '960000 milliseconds'
        {% endcall %}
        {% set effective_settings = load_result('stage3_settings_effective')['data'][0] %}
        {% if effective_settings[0] != '0' or effective_settings[1] != 'off'
              or effective_settings[2] is not sameas true %}
            {% do exceptions.raise_compiler_error('순서형 퍼널 CTAS 로컬 실행 설정을 확인할 수 없습니다.') %}
        {% endif %}
    {% endif %}
    {% set guarded_fct_events = model.name == 'fct_events'
        and var('stage3_fct_events_execution', false) is sameas true %}
    {% if guarded_fct_events %}
        {# 트랜잭션 밖에서 기존 타임아웃을 보존하고 팩트 CTAS에만 유한 예산을 적용한다. #}
        {% call statement('stage3_fct_events_timeout_before', fetch_result=true, auto_begin=false) %}
            select current_setting('statement_timeout')
        {% endcall %}
        {% set previous_fct_events_timeout = load_result('stage3_fct_events_timeout_before')['data'][0][0] %}
        {% call statement('stage3_fct_events_timeout_local', auto_begin=true) %}
            set local statement_timeout = '360000ms';
        {% endcall %}
        {% call statement('stage3_fct_events_timeout_effective', fetch_result=true) %}
            select current_setting('statement_timeout')::interval = interval '360 seconds'
        {% endcall %}
        {% if load_result('stage3_fct_events_timeout_effective')['data'][0][0] is not sameas true %}
            {% do exceptions.raise_compiler_error('팩트 CTAS 로컬 타임아웃을 확인할 수 없습니다.') %}
        {% endif %}
    {% endif %}
    {% set guarded_dim_product = model.name == 'dim_product'
        and var('stage3_dim_product_execution', false) is sameas true %}
    {% if guarded_dim_product %}
        {# 트랜잭션 밖에서 기존 타임아웃을 보존하고 상품 CTAS에만 유한 예산을 적용한다. #}
        {% call statement('stage3_dim_product_timeout_before', fetch_result=true, auto_begin=false) %}
            select current_setting('statement_timeout')
        {% endcall %}
        {% set previous_dim_product_timeout = load_result('stage3_dim_product_timeout_before')['data'][0][0] %}
        {% call statement('stage3_dim_product_timeout_local', auto_begin=true) %}
            set local statement_timeout = '240000ms';
        {% endcall %}
        {% call statement('stage3_dim_product_timeout_effective', fetch_result=true) %}
            select current_setting('statement_timeout')::interval = interval '240 seconds'
        {% endcall %}
        {% if load_result('stage3_dim_product_timeout_effective')['data'][0][0] is not sameas true %}
            {% do exceptions.raise_compiler_error('상품 CTAS 로컬 타임아웃을 확인할 수 없습니다.') %}
        {% endif %}
    {% endif %}
    {% set guarded_dim_category = model.name == 'dim_category'
        and var('stage3_dim_category_execution', false) is sameas true %}
    {% if guarded_dim_category %}
        {# 트랜잭션 밖에서 기존 타임아웃을 보존하고 카테고리 CTAS에만 유한 예산을 적용한다. #}
        {% call statement('stage3_dim_category_timeout_before', fetch_result=true, auto_begin=false) %}
            select current_setting('statement_timeout')
        {% endcall %}
        {% set previous_dim_category_timeout = load_result('stage3_dim_category_timeout_before')['data'][0][0] %}
        {% call statement('stage3_dim_category_timeout_local', auto_begin=true) %}
            set local statement_timeout = '240000ms';
        {% endcall %}
        {% call statement('stage3_dim_category_timeout_effective', fetch_result=true) %}
            select current_setting('statement_timeout')::interval = interval '240 seconds'
        {% endcall %}
        {% if load_result('stage3_dim_category_timeout_effective')['data'][0][0] is not sameas true %}
            {% do exceptions.raise_compiler_error('카테고리 CTAS 로컬 타임아웃을 확인할 수 없습니다.') %}
        {% endif %}
    {% endif %}
    {% call statement('main') %}
        create table {{ target_relation }} as
        {{ sql }}
    {% endcall %}
    {% if guarded_fct_events %}
        {# ANALYZE 전에 이전 예산을 트랜잭션 로컬로 복원하고 확인한다. #}
        {% call statement('stage3_fct_events_timeout_restore', auto_begin=false) %}
            set local statement_timeout = '{{ previous_fct_events_timeout | replace("'", "''") }}';
        {% endcall %}
        {% call statement('stage3_fct_events_timeout_analyze', fetch_result=true, auto_begin=false) %}
            select current_setting('statement_timeout')
        {% endcall %}
        {% if load_result('stage3_fct_events_timeout_analyze')['data'][0][0] != previous_fct_events_timeout %}
            {% do exceptions.raise_compiler_error('팩트 ANALYZE 전 타임아웃 복원을 확인할 수 없습니다.') %}
        {% endif %}
    {% endif %}
    {% if guarded_dim_product %}
        {# ANALYZE 전에 이전 예산을 트랜잭션 로컬로 복원하고 확인한다. #}
        {% call statement('stage3_dim_product_timeout_restore', auto_begin=false) %}
            set local statement_timeout = '{{ previous_dim_product_timeout | replace("'", "''") }}';
        {% endcall %}
        {% call statement('stage3_dim_product_timeout_analyze', fetch_result=true, auto_begin=false) %}
            select current_setting('statement_timeout')
        {% endcall %}
        {% if load_result('stage3_dim_product_timeout_analyze')['data'][0][0] != previous_dim_product_timeout %}
            {% do exceptions.raise_compiler_error('상품 ANALYZE 전 타임아웃 복원을 확인할 수 없습니다.') %}
        {% endif %}
    {% endif %}
    {% if guarded_dim_category %}
        {# ANALYZE 전에 이전 예산을 트랜잭션 로컬로 복원하고 확인한다. #}
        {% call statement('stage3_dim_category_timeout_restore', auto_begin=false) %}
            set local statement_timeout = '{{ previous_dim_category_timeout | replace("'", "''") }}';
        {% endcall %}
        {% call statement('stage3_dim_category_timeout_analyze', fetch_result=true, auto_begin=false) %}
            select current_setting('statement_timeout')
        {% endcall %}
        {% if load_result('stage3_dim_category_timeout_analyze')['data'][0][0] != previous_dim_category_timeout %}
            {% do exceptions.raise_compiler_error('카테고리 ANALYZE 전 타임아웃 복원을 확인할 수 없습니다.') %}
        {% endif %}
    {% endif %}
    {# 바로 위 CTAS가 성공한 동일 관계만 분석한다. 실패하면 커밋하지 않는다. #}
    {% call statement('analyze') %}
        analyze {{ target_relation }}
    {% endcall %}
    {% do adapter.commit() %}
    {% if guarded_funnel %}
        {# 커밋 후 로컬 설정이 원래 값으로 복원됐는지만 확인한다. #}
        {% call statement('stage3_settings_restored', fetch_result=true, auto_begin=false) %}
            select current_setting('max_parallel_workers_per_gather'),
                   current_setting('enable_nestloop'), current_setting('statement_timeout')
        {% endcall %}
        {% if load_result('stage3_settings_restored')['data'][0] != previous_settings %}
            {% do exceptions.raise_compiler_error('순서형 퍼널 커밋 후 실행 설정 복원을 확인할 수 없습니다.') %}
        {% endif %}
    {% endif %}
    {% if guarded_fct_events %}
        {# 커밋 후 세션 타임아웃도 트랜잭션 시작 전 값인지 확인한다. #}
        {% call statement('stage3_fct_events_timeout_restored', fetch_result=true, auto_begin=false) %}
            select current_setting('statement_timeout')
        {% endcall %}
        {% if load_result('stage3_fct_events_timeout_restored')['data'][0][0] != previous_fct_events_timeout %}
            {% do exceptions.raise_compiler_error('팩트 커밋 후 타임아웃 복원을 확인할 수 없습니다.') %}
        {% endif %}
    {% endif %}
    {% if guarded_dim_product %}
        {# 커밋 후 세션 타임아웃도 트랜잭션 시작 전 값인지 확인한다. #}
        {% call statement('stage3_dim_product_timeout_restored', fetch_result=true, auto_begin=false) %}
            select current_setting('statement_timeout')
        {% endcall %}
        {% if load_result('stage3_dim_product_timeout_restored')['data'][0][0] != previous_dim_product_timeout %}
            {% do exceptions.raise_compiler_error('상품 커밋 후 타임아웃 복원을 확인할 수 없습니다.') %}
        {% endif %}
    {% endif %}
    {% if guarded_dim_category %}
        {# 커밋 후 세션 타임아웃도 트랜잭션 시작 전 값인지 확인한다. #}
        {% call statement('stage3_dim_category_timeout_restored', fetch_result=true, auto_begin=false) %}
            select current_setting('statement_timeout')
        {% endcall %}
        {% if load_result('stage3_dim_category_timeout_restored')['data'][0][0] != previous_dim_category_timeout %}
            {% do exceptions.raise_compiler_error('카테고리 커밋 후 타임아웃 복원을 확인할 수 없습니다.') %}
        {% endif %}
    {% endif %}
    {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}
