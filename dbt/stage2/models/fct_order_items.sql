{{ config(materialized='stage2_fixture_table') }}

-- 구매 행을 세션과 파생 상품 ID로 묶고 NULL 가격은 금액 연산에서만 제외한다.
with purchases as (
    select
        session_key,
        product_id,
        count(*) as purchase_event_count,
        sum(price_at_event) as purchase_price_sum,
        count(distinct price_at_event) as distinct_price_count,
        min(price_at_event) as min_price,
        max(price_at_event) as max_price,
        -- 집계 안에 다른 출처가 섞이면 그 원값을 남겨 출처 검사에서 검출한다.
        coalesce(min(nullif(data_origin, 'real')), min(data_origin)) as data_origin
    from {{ ref('fct_events') }}
    where event_type = 'purchase'
    group by session_key, product_id
)

-- 귀속일은 해당 세션의 시작일을 사용한다.
select
    p.session_key,
    p.product_id,
    s.session_start_date,
    p.purchase_event_count,
    p.purchase_price_sum,
    p.distinct_price_count,
    p.min_price,
    p.max_price,
    p.data_origin
from purchases as p
left join {{ ref('fct_sessions') }} as s on s.session_key = p.session_key
