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
), ranked_views as (
    -- 첫 조회 시각이 같으면 원천 이벤트 ID가 작은 행의 카테고리를 사용한다.
    select
        events.*,
        row_number() over (
            partition by session_key, product_id
            order by event_ts_utc, source_event_id
        ) as view_rank
    from events
    where event_type = 'view' and product_id is not null
), first_later_carts as (
    select
        v.session_start_date,
        v.session_status,
        v.session_key,
        v.product_id,
        v.category_id,
        min(e.event_ts_utc) as cart_ts
    from ranked_views as v
    left join events as e
        on e.session_key = v.session_key and e.product_id = v.product_id
        and e.event_type = 'cart' and e.event_ts_utc > v.event_ts_utc
    where v.view_rank = 1
    group by v.session_start_date, v.session_status, v.session_key, v.product_id, v.category_id
), reached as (
    select
        c.session_start_date,
        c.session_status,
        c.session_key,
        c.product_id,
        c.category_id,
        c.cart_ts,
        min(e.event_ts_utc) as purchase_ts
    from first_later_carts as c
    left join events as e
        on e.session_key = c.session_key and e.product_id = c.product_id
        and e.event_type = 'purchase' and e.event_ts_utc > c.cart_ts
    group by c.session_start_date, c.session_status, c.session_key, c.product_id, c.category_id, c.cart_ts
), counts as (
    select
        categories.session_start_date,
        categories.category_id,
        scopes.session_scope,
        count(reached.session_key) as view_reach,
        count(reached.cart_ts) as cart_reach,
        count(reached.purchase_ts) as purchase_reach
    from categories
    cross join (values ('final'), ('all_states')) as scopes(session_scope)
    left join reached
        on reached.session_start_date = categories.session_start_date
        and reached.category_id is not distinct from categories.category_id
        and (scopes.session_scope = 'all_states' or reached.session_status = 'final')
    group by categories.session_start_date, categories.category_id, scopes.session_scope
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
from counts
