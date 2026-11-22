{{ config(materialized='stage2_fixture_table') }}

-- 현재 입력에 관측된 UTC 날짜만 날짜 차원에 넣는다.
with observed_dates as (
    select distinct event_date
    from {{ source('stage2_run', 'silver_events') }}
)

select
    to_char(event_date::timestamp, 'YYYYMMDD')::integer as date_key,
    event_date as date,
    extract(year from event_date)::integer as year,
    extract(month from event_date)::integer as month,
    extract(day from event_date)::integer as day,
    extract(isodow from event_date)::integer as isodow,
    extract(isodow from event_date) in (6, 7) as is_weekend
from observed_dates
