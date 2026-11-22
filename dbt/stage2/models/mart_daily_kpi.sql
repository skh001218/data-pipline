{{ config(materialized='stage2_fixture_table') }}

with real_sessions as (
    select
        session_key,
        user_id,
        session_start_date,
        session_status,
        has_view,
        has_cart,
        has_purchase
    from {{ ref('fct_sessions') }}
    where data_origin = 'real'
),
mart_dates as (
    {{ stage2_mart_dates() }}
),
session_scopes(session_scope) as (
    values ('final'), ('all_states')
),
daily_counts as (
    select
        d.session_start_date,
        scope.session_scope,
        count(distinct s.user_id) as active_users,
        count(s.session_key) as sessions,
        count(*) filter (where s.has_view) as view_sessions,
        count(*) filter (where s.has_cart) as cart_sessions,
        count(*) filter (where s.has_purchase) as purchase_sessions,
        sum(o.purchase_price_sum) as approx_revenue
    from mart_dates as d
    cross join session_scopes as scope
    left join real_sessions as s
        on s.session_start_date = d.session_start_date
        and (scope.session_scope = 'all_states' or s.session_status = 'final')
    -- 주문 팩트는 복합 세션 키당 한 행이다. 구매액이 없어도 구매 세션은 센다.
    left join {{ ref('fct_orders') }} as o
        on o.session_key = s.session_key
        and o.data_origin = 'real'
    group by d.session_start_date, scope.session_scope
)
select
    session_start_date,
    session_scope,
    active_users,
    sessions,
    view_sessions,
    cart_sessions,
    purchase_sessions,
    purchase_sessions as orders,
    approx_revenue,
    purchase_sessions as purchase_session_rate_numerator,
    sessions as purchase_session_rate_denominator,
    purchase_sessions::numeric / nullif(sessions, 0) as purchase_session_rate,
    'v1' as metrics_rule_version,
    'real' as data_origin
from daily_counts
