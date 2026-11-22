{{ config(materialized='stage2_fixture_table') }}

-- 타입이 있는 금액을 그대로 연결해 NULL 금액의 이벤트도 유지한다.
select
    source_event_id,
    event_ts_utc,
    event_date,
    session_key,
    user_id,
    product_id,
    category_id,
    event_type,
    price as price_at_event,
    quality_flags,
    data_origin
from {{ source('stage2_run', 'silver_events') }}
