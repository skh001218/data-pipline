-- 전체 변경 입력을 사용하는 단계에서 두 결과의 구간, 현재 상태와 이벤트 매칭을 검사한다.
{% set products = source('stage2_scd2', 'products') %}
with methods(method) as (
    values ('a'), ('b')
), versions as (
    select 'a' as method, product_id, is_deleted,
           dbt_valid_from as valid_from, dbt_valid_to as valid_to
    from {{ ref('dim_product_scd2_a') }}
    union all
    select 'b' as method, product_id, is_deleted, valid_from, valid_to
    from {{ ref('dim_product_scd2_b') }}
), ordered as (
    select *,
           lead(valid_from) over (partition by method, product_id order by valid_from) as following,
           count(*) over (partition by method, product_id, valid_from) as versions_at_start
    from versions
), latest_input as (
    select distinct on (product_id) product_id, is_deleted
    from {{ products }}
    order by product_id, updated_at desc
), expected_current as (
    select m.method, i.product_id, i.is_deleted
    from methods as m cross join latest_input as i
), actual_current as (
    select method, product_id, count(*) as open_count,
           count(*) filter (where not is_deleted) as active_count
    from versions
    where valid_to is null
    group by method, product_id
), event_matches as (
    select m.method, e.product_id, e.event_id
    from methods as m
    cross join {{ products.include(identifier=False) }}.{{ adapter.quote('events') }} as e
    left join versions as v
        on v.method = m.method
       and v.product_id = e.product_id
       and e.event_ts >= v.valid_from
       and (e.event_ts < v.valid_to or v.valid_to is null)
    group by m.method, e.product_id, e.event_id
    having count(v.valid_from) <> 1
)
select method, product_id, null::text as event_id, 'interval' as violation
from ordered
where valid_from is null or is_deleted is null or versions_at_start <> 1
   or valid_to <= valid_from
   or (following is not null and (valid_to is null or valid_to > following))
union all
select method, product_id, null::text as event_id, 'current' as violation
from expected_current as e
full join actual_current as a using (method, product_id)
where e.is_deleted is null or a.open_count is distinct from 1
   or a.active_count is distinct from (case when e.is_deleted then 0 else 1 end)
union all
select method, product_id, event_id, 'as_of' as violation
from event_matches
