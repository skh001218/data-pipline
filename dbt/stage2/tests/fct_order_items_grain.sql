-- 동일한 세션과 상품 조합이 여러 행인 경우 그 키를 반환한다.
select session_key, product_id
from {{ ref('fct_order_items') }}
group by session_key, product_id
having count(*) > 1
