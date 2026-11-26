{{ config(materialized='stage2_fixture_table') }}

-- 결측을 파생한 후 브랜드와 카테고리의 최신 관측을 각각 고른다.
with observations as not materialized (
    select
        {{ stage2_nullable('s.product_id') }} as product_id,
        {{ stage2_nullable('s.brand') }} as brand,
        {{ stage2_nullable('s.category_id') }} as category_id,
        s.event_ts_utc,
        s.source_event_id
    from {{ source('stage2_run', 'silver_events') }} as s
),

product_observations as (
    select
        product_id,
        min(event_ts_utc) as first_seen,
        max(event_ts_utc) as last_seen,
        count(distinct brand) as distinct_brand_count,
        count(distinct category_id) as distinct_category_id_count
    from observations
    where product_id is not null
    group by product_id
),

latest_brand as (
    select distinct on (product_id) product_id, brand
    from observations
    where brand is not null
    order by product_id, event_ts_utc desc, source_event_id desc
),

latest_category as (
    select distinct on (product_id) product_id, category_id
    from observations
    where category_id is not null
    order by product_id, event_ts_utc desc, source_event_id desc
)

select
    p.product_id,
    coalesce(b.brand, 'unknown') as brand,
    c.category_id,
    p.first_seen,
    p.last_seen,
    p.distinct_brand_count,
    p.distinct_category_id_count
from product_observations as p
left join latest_brand as b on b.product_id = p.product_id
left join latest_category as c on c.product_id = p.product_id
