{{ config(materialized='stage2_fixture_table') }}
{% set session_context = stage2_session_context() %}

-- 같은 사용자의 원본 세션을 묶고 staging의 세션 키와 출처를 그대로 유지한다.
with session_events as (
    select
        session_key,
        user_id,
        user_session,
        min(event_ts_utc) as first_event_ts,
        max(event_ts_utc) as last_event_ts,
        count(*) as event_count,
        count(*) filter (where event_type = 'view') as view_event_count,
        count(*) filter (where event_type = 'cart') as cart_event_count,
        count(*) filter (where event_type = 'purchase') as purchase_event_count,
        data_origin
    from {{ source('stage2_run', 'silver_events') }}
    group by session_key, user_id, user_session, data_origin
)

-- 첫 이벤트의 UTC 날짜에 귀속하고 24시간을 초과한 세션에도 집계값을 남긴다.
select
    session_key,
    user_id,
    user_session,
    (first_event_ts at time zone 'UTC')::date as session_start_date,
    first_event_ts,
    last_event_ts,
    (last_event_ts at time zone 'UTC')::date as last_event_date,
    event_count,
    view_event_count,
    cart_event_count,
    purchase_event_count,
    view_event_count > 0 as has_view,
    cart_event_count > 0 as has_cart,
    purchase_event_count > 0 as has_purchase,
    extract(epoch from (last_event_ts - first_event_ts)) > 86400 as long_session,
    -- 하루 이상 경과한 세션을 먼저 확정하고 남은 세션에 적재 경계를 적용한다.
    case
        when date '{{ session_context.processed_date }}' - (last_event_ts at time zone 'UTC')::date >= 1
            then 'final'
        when date '{{ session_context.processed_date }}' = date '{{ session_context.range_end_date }}'
            then 'incomplete_at_boundary'
        else 'open'
    end as session_status,
    data_origin
from session_events
