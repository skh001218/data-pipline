{{ config(materialized='stage2_fixture_table') }}

with events as (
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
), first_views as (
    -- 조회를 먼저 정렬하고 같은 조회 시각에서는 작은 원천 이벤트 ID로 대표 행을 고른다.
    select
        events.*,
        row_number() over session_product as view_rank,
        min(event_ts_utc) filter (where event_type = 'view') over session_product as view_ts
    from events
    where product_id is not null and event_type in ('view', 'cart', 'purchase')
    window session_product as (
        partition by session_key, product_id
        order by (event_type = 'view') desc, event_ts_utc asc nulls last, source_event_id asc nulls last
        rows between unbounded preceding and unbounded following
    )
), first_later_carts as (
    -- 조회보다 엄격히 늦은 장바구니 중 최초 시각을 같은 세션·상품에 붙인다.
    select
        first_views.*,
        min(event_ts_utc) filter (where event_type = 'cart' and event_ts_utc > view_ts)
            over (partition by session_key, product_id) as cart_ts
    from first_views
), reached as (
    -- 최초 장바구니보다 엄격히 늦은 구매 중 최초 시각을 같은 세션·상품에 붙인다.
    select
        session_start_date,
        session_status,
        category_id,
        event_type,
        view_rank,
        cart_ts,
        min(event_ts_utc) filter (where event_type = 'purchase' and event_ts_utc > cart_ts)
            over (partition by session_key, product_id) as purchase_ts
    from first_later_carts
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
