{{ config(materialized='stage2_fixture_table') }}

-- 구매 이벤트를 세션별로 세고 타입이 지정된 가격만 합산한다.
with purchases as (
    select
        session_key,
        min(event_ts_utc) as order_ts,
        count(*) as purchase_event_count,
        sum(price_at_event) as purchase_price_sum,
        -- 집계 안에 다른 출처가 섞이면 그 원값을 남겨 출처 검사에서 검출한다.
        coalesce(min(nullif(data_origin, 'real')), min(data_origin)) as data_origin
    from {{ ref('fct_events') }}
    where event_type = 'purchase'
    group by session_key
)

-- 세션에서 사용자·귀속일·상태를 가져오고 현재 입력의 사용자별 첫 주문을 매긴다.
select
    p.session_key,
    s.user_id,
    s.session_start_date,
    s.session_status,
    p.order_ts,
    p.purchase_event_count,
    p.purchase_price_sum,
    row_number() over (
        partition by s.user_id
        order by p.order_ts, p.session_key collate "C"
    ) = 1 as is_first_order,
    p.data_origin
from purchases as p
left join {{ ref('fct_sessions') }} as s on s.session_key = p.session_key
