{{ config(materialized='stage2_fixture_table') }}

-- 이벤트에서 관측된 조합마다 결측을 포함한 동일한 키를 만든다.
with combinations as (
    select distinct
        {{ stage2_nullable('s.product_id') }} as product_id,
        {{ stage2_nullable('s.brand') }} as brand,
        {{ stage2_nullable('s.category_id') }} as category_id
    from {{ source('stage2_run', 'silver_events') }} as s
)

select
    {{ stage2_attr_combo_key('product_id', 'brand', 'category_id') }} as attr_combo_sk,
    product_id,
    brand,
    category_id
from combinations
