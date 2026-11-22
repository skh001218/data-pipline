{{ config(materialized='stage2_fixture_table') }}

-- silver의 식별자와 타입이 있는 금액을 유지하고 관측 속성을 공통 규칙으로 파생한다.
with events as (
    select
        s.source_event_id,
        s.event_ts_utc,
        s.event_ts_utc at time zone 'UTC' as event_ts,
        s.event_date,
        s.session_key,
        s.user_id,
        {{ stage2_nullable('s.product_id') }} as product_id,
        {{ stage2_nullable('s.brand') }} as brand,
        {{ stage2_nullable('s.category_id') }} as category_id,
        s.event_type,
        s.price as price_at_event,
        s.quality_flags,
        s.data_origin,
        {{ stage2_nullable('s.category_code') }} as category_code
    from {{ source('stage2_run', 'silver_events') }} as s
)

-- 여섯 차원에 왼쪽 조인하고 필수 차원에 매칭되지 않은 행은 키 검사로 검출한다.
select
    e.source_event_id,
    e.event_ts_utc,
    e.event_date,
    e.session_key,
    e.user_id,
    e.product_id,
    e.category_id,
    e.event_type,
    e.price_at_event,
    e.quality_flags,
    e.data_origin,
    d.date_key,
    t.time_key,
    a.attr_combo_sk,
    e.brand,
    e.category_code
from events as e
left join {{ ref('dim_date') }} as d
    on d.date = e.event_ts::date
left join {{ ref('dim_time') }} as t
    on t.time_key = extract(hour from e.event_ts)::int * 60
        + extract(minute from e.event_ts)::int
left join {{ ref('dim_user') }} as u on u.user_id = e.user_id
left join {{ ref('dim_product') }} as p on p.product_id = e.product_id
left join {{ ref('dim_category') }} as c on c.category_id = e.category_id
left join {{ ref('dim_product_attr_combo') }} as a
    on a.attr_combo_sk = {{ stage2_attr_combo_key('e.product_id', 'e.brand', 'e.category_id') }}
