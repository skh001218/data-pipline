{{ config(materialized='stage2_fixture_table') }}

-- 소비자별 필터·열 선택을 허용하고 공통 events의 강제 materialization 경계를 피한다.
with events as not materialized (
    select
        s.session_start_date,
        s.session_status,
        s.session_key,
        {{ stage2_nullable('e.category_id') }} as category_id,
        e.product_id,
        e.event_type,
        e.event_ts_utc,
        e.source_event_id
    from {{ ref('fct_sessions') }} as s
    join {{ ref('fct_events') }} as e on e.session_key = s.session_key
    where s.data_origin = 'real' and e.data_origin = 'real'
), categories as (
    select distinct session_start_date, category_id from events
), first_view_times as (
    -- 넓은 view 행을 정렬하기 전에 세션·상품·최초시각 세 열로 선택 키를 좁힌다.
    -- MIN은 NULL을 뒤로 보는 최초시각과 같고, 모두 NULL이면 NULL 키를 남긴다.
    select session_key, product_id, min(event_ts_utc) as view_ts
    from events
    where product_id is not null and event_type = 'view'
    group by session_key, product_id
), first_views as (
    -- 최초시각에 실제 존재하는 행만 돌려받아 그 안에서 원천 ID NULLS LAST를 적용한다.
    -- ID를 별도 MIN으로 섞지 않으며 중복/동률 행도 마지막 rank=1에서 한 행만 보존한다.
    select
        e.session_start_date,
        e.session_status,
        e.session_key,
        e.category_id,
        e.product_id,
        e.event_type,
        row_number() over (
            partition by e.session_key, e.product_id
            order by e.event_ts_utc asc nulls last, e.source_event_id asc nulls last
        ) as view_rank,
        e.event_ts_utc as view_ts
    from events as e
    join first_view_times as t
        on t.session_key = e.session_key and t.product_id = e.product_id
        and t.view_ts is not distinct from e.event_ts_utc
    where e.product_id is not null and e.event_type = 'view'
), representative_views as (
    select * from first_views where view_rank = 1
), first_later_carts as (
    -- 대표 조회 키만 보존한다. 조회 없는 장바구니는 최종 reached에 연결되지 않는다.
    select
        coalesce(v.session_key, e.session_key) as session_key,
        coalesce(v.product_id, e.product_id) as product_id,
        min(e.event_ts_utc) filter (where e.event_ts_utc > v.view_ts) as cart_ts
    from representative_views as v
    left join (
        select session_key, product_id, event_ts_utc
        from events
        where event_type = 'cart'
    ) as e
        on e.session_key = v.session_key and e.product_id = v.product_id
    group by coalesce(v.session_key, e.session_key), coalesce(v.product_id, e.product_id)
), first_later_purchases as (
    -- 조회에서 이어진 키만 보존하며 최초 장바구니보다 엄격히 늦은 구매만 집계한다.
    select
        coalesce(c.session_key, e.session_key) as session_key,
        coalesce(c.product_id, e.product_id) as product_id,
        min(e.event_ts_utc) filter (where e.event_ts_utc > c.cart_ts) as purchase_ts
    from first_later_carts as c
    left join (
        select session_key, product_id, event_ts_utc
        from events
        where event_type = 'purchase'
    ) as e
        on e.session_key = c.session_key and e.product_id = c.product_id
    group by coalesce(c.session_key, e.session_key), coalesce(c.product_id, e.product_id)
), reached as (
    -- 후속 도달이 없어도 대표 조회의 날짜·상태·카테고리를 그대로 남긴다.
    select
        v.session_start_date,
        v.session_status,
        v.category_id,
        v.event_type,
        v.view_rank,
        c.cart_ts,
        p.purchase_ts
    from representative_views as v
    left join first_later_carts as c
        on c.session_key = v.session_key and c.product_id = v.product_id
    left join first_later_purchases as p
        on p.session_key = v.session_key and p.product_id = v.product_id
), scopes(session_scope) as (
    values ('final'), ('all_states')
), counts as (
    -- 대표 조회 한 행으로 세션·상품을 세고 날짜·카테고리·범위별로 먼저 집계한다.
    select
        r.session_start_date,
        r.category_id,
        scopes.session_scope,
        count(*) as view_reach,
        count(r.cart_ts) as cart_reach,
        count(r.purchase_ts) as purchase_reach
    from reached as r
    cross join scopes
    where r.event_type = 'view' and r.view_rank = 1
        and (scopes.session_scope = 'all_states' or r.session_status = 'final')
    group by r.session_start_date, r.category_id, scopes.session_scope
), category_counts as (
    -- 모든 이벤트의 카테고리를 남기고 순서형 도달이 없으면 집계값을 0으로 채운다.
    select
        categories.session_start_date,
        categories.category_id,
        scopes.session_scope,
        coalesce(counts.view_reach, 0) as view_reach,
        coalesce(counts.cart_reach, 0) as cart_reach,
        coalesce(counts.purchase_reach, 0) as purchase_reach
    from categories
    cross join scopes
    left join counts
        on counts.session_start_date = categories.session_start_date
        and counts.category_id is not distinct from categories.category_id
        and counts.session_scope = scopes.session_scope
)
select
    session_start_date,
    coalesce(category_id, '__missing_category_id__') as category_key,
    category_id is null as category_id_missing,
    session_scope,
    view_reach,
    cart_reach,
    purchase_reach,
    cart_reach::numeric / nullif(view_reach, 0) as cart_per_view_rate,
    purchase_reach::numeric / nullif(cart_reach, 0) as purchase_per_cart_rate,
    'v1'::text as metrics_rule_version,
    'real'::text as data_origin
from category_counts
