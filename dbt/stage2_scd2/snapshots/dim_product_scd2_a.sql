{% snapshot dim_product_scd2_a %}

{{ config(
    strategy='timestamp',
    unique_key='product_id',
    updated_at='updated_at',
    hard_deletes='ignore'
) }}

-- 현재 관측 입력은 유지 중인 명시적 tombstone도 포함한다.
select product_id, price, brand, category_id, is_deleted, updated_at, snapshot_ts
from {{ source('stage2_scd2', 'products') }}

{% endsnapshot %}
