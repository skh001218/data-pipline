{{ config(materialized='stage2_fixture_table') }}

-- 공용 결측 기준을 적용하면서 원문 카테고리 값은 그대로 보존한다.
with normalized as (
    select
        {{ stage2_nullable('s.category_id') }} as category_id,
        {{ stage2_nullable('s.category_code') }} as category_code,
        s.event_ts_utc,
        s.source_event_id
    from {{ source('stage2_run', 'silver_events') }} as s
),
latest as (
    -- ID가 있는 행에서 비결측 코드를 우선하고 시각과 이벤트 ID로 최신값을 고른다.
    select distinct on (category_id)
        category_id,
        category_code,
        string_to_array(category_code, '.') as levels
    from normalized
    where category_id is not null
    order by category_id, (category_code is null), event_ts_utc desc, source_event_id desc
)

-- 전체 코드가 결측이면 unknown으로 표시한다. 배열 범위 밖 단계는 NULL이다.
select
    category_id,
    coalesce(category_code, 'unknown') as category_code,
    category_code is null as category_code_missing,
    case when category_code is null then 'unknown' else levels[1] end as level1,
    case when category_code is null then 'unknown' else levels[2] end as level2,
    case when category_code is null then 'unknown' else levels[3] end as level3
from latest
