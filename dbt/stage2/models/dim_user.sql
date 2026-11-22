{{ config(materialized='stage2_fixture_table') }}

-- 현재 입력에서 첫 관측과 real 구매의 최초 시각을 사용자별로 집계한다.
with user_observations as (
    select
        user_id,
        min((event_ts_utc at time zone 'UTC')::date) as first_seen_date,
        min(event_ts_utc) filter (
            where event_type = 'purchase' and data_origin = 'real'
        ) as first_purchase_ts
    from {{ source('stage2_run', 'silver_events') }}
    group by user_id
)

select
    user_id,
    first_seen_date,
    first_purchase_ts,
    date_trunc('month', first_purchase_ts at time zone 'UTC')::date
        as first_purchase_cohort_month
from user_observations
