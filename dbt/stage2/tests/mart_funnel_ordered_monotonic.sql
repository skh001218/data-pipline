{{ config(severity='error') }}

select session_start_date, category_key, session_scope, view_reach, cart_reach, purchase_reach
from {{ ref('mart_funnel_ordered') }}
where purchase_reach > cart_reach or cart_reach > view_reach
