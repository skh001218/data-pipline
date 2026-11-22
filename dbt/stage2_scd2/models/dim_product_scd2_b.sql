{{ config(materialized='table') }}

with ordered_changes as (
    select
        product_id,
        price,
        brand,
        category_id,
        is_deleted,
        updated_at,
        lag(updated_at) over business_time as previous_updated_at,
        lag(price) over business_time as previous_price,
        lag(brand) over business_time as previous_brand,
        lag(category_id) over business_time as previous_category_id,
        lag(is_deleted) over business_time as previous_is_deleted
    from {{ source('stage2_scd2', 'products') }}
    window business_time as (partition by product_id order by updated_at)
),

state_starts as (
    -- 과거 변경을 끼워 넣은 뒤 업무 시각상 연속으로 같은 상태는 첫 행만 남긴다.
    select product_id, price, brand, category_id, is_deleted, updated_at
    from ordered_changes
    where previous_updated_at is null
        or price is distinct from previous_price
        or brand is distinct from previous_brand
        or category_id is distinct from previous_category_id
        or is_deleted is distinct from previous_is_deleted
)

select
    product_id,
    price,
    brand,
    category_id,
    is_deleted,
    updated_at as valid_from,
    lead(updated_at) over (partition by product_id order by updated_at) as valid_to
from state_starts
