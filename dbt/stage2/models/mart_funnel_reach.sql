{{ config(materialized='stage2_fixture_table') }}

with events as (
    select
        s.session_start_date,
        s.session_status,
        s.session_key,
        {{ stage2_nullable('e.category_id') }} as category_id,
        e.event_type
    from {{ ref('fct_sessions') }} as s
    join {{ ref('fct_events') }} as e on e.session_key = s.session_key
    where s.data_origin = 'real' and e.data_origin = 'real'
), reached as (
    -- 세션 안에서 상품과 발생 순서에 관계없이 카테고리별 도달 여부를 구한다.
    select
        session_start_date,
        session_status,
        session_key,
        category_id,
        bool_or(event_type = 'view') as viewed,
        bool_or(event_type = 'cart') as carted,
        bool_or(event_type = 'purchase') as purchased
    from events
    group by session_start_date, session_status, session_key, category_id
), scoped as (
    select
        reached.*,
        scopes.session_scope,
        scopes.session_scope = 'all_states' or reached.session_status = 'final' as in_scope
    from reached
    cross join (values ('final'), ('all_states')) as scopes(session_scope)
), counts as (
    select
        session_start_date,
        category_id,
        session_scope,
        count(*) filter (where in_scope and viewed) as view_sessions,
        count(*) filter (where in_scope and carted) as cart_sessions,
        count(*) filter (where in_scope and purchased) as purchase_sessions,
        count(*) filter (where in_scope and viewed and purchased) as view_purchase_sessions
    from scoped
    group by session_start_date, category_id, session_scope
)
select
    session_start_date,
    coalesce(category_id, '__missing_category_id__') as category_key,
    category_id is null as category_id_missing,
    session_scope,
    view_sessions,
    cart_sessions,
    purchase_sessions,
    cart_sessions::numeric / nullif(view_sessions, 0) as cart_per_view_rate,
    purchase_sessions::numeric / nullif(cart_sessions, 0) as purchase_per_cart_rate,
    view_purchase_sessions,
    view_purchase_sessions::numeric / nullif(view_sessions, 0) as view_session_purchase_rate,
    'v1'::text as metrics_rule_version,
    'real'::text as data_origin
from counts
