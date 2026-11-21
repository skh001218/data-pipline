-- 첫 cart별로 창 안의 구매와 늦은 동일 세션 구매를 각각 기록한다.
CREATE TEMP VIEW cart_ledger AS
WITH first_carts AS (
    SELECT session_key, user_key, product_id, min(event_ts) AS cart_ts
    FROM eligible_events
    WHERE event_type = 'cart' AND product_id IS NOT NULL
    GROUP BY session_key, user_key, product_id
), cart_windows AS (
    SELECT *, cart_ts + INTERVAL '7 days' AS window_end
    FROM first_carts
), matched AS (
    SELECT c.session_key, c.product_id, c.cart_ts,
           c.window_end < o.end_date AS complete_window,
           count(*) FILTER (WHERE p.session_key = c.session_key
                             AND p.event_ts <= c.window_end) > 0 AS bought_in_session,
           count(*) FILTER (WHERE p.session_key <> c.session_key
                             AND p.event_ts <= c.window_end) > 0 AS bought_in_other_session,
           count(*) FILTER (WHERE p.session_key = c.session_key
                             AND p.event_ts > c.window_end) > 0 AS late_same_session_purchase
    FROM cart_windows c
    CROSS JOIN observation o
    LEFT JOIN eligible_events p
      ON p.user_key = c.user_key AND p.product_id = c.product_id
     AND p.event_type = 'purchase' AND p.event_ts > c.cart_ts
     AND (p.event_ts <= c.window_end OR p.session_key = c.session_key)
    GROUP BY c.session_key, c.product_id, c.cart_ts, c.window_end, o.end_date
)
SELECT session_key, product_id, cart_ts, complete_window, late_same_session_purchase,
       CASE WHEN bought_in_session THEN 'SAME_SESSION'
            WHEN bought_in_other_session THEN 'FOLLOWUP'
            WHEN complete_window THEN 'NO_PURCHASE'
            ELSE 'NONE_OBSERVED' END AS observed_outcome
FROM matched;

CREATE TEMP VIEW report_cart_7day AS
SELECT count(*) FILTER (WHERE complete_window) AS complete_cart_pairs,
       count(*) FILTER (WHERE complete_window AND observed_outcome = 'SAME_SESSION') AS same_session_purchase,
       count(*) FILTER (WHERE complete_window AND observed_outcome = 'FOLLOWUP') AS followup_purchase,
       count(*) FILTER (WHERE complete_window AND observed_outcome = 'NO_PURCHASE') AS no_purchase,
       draft_ratio(same_session_purchase + followup_purchase, complete_cart_pairs) AS purchase_rate,
       count(*) FILTER (WHERE NOT complete_window) AS incomplete_cart_pairs,
       count(*) FILTER (WHERE NOT complete_window AND observed_outcome = 'SAME_SESSION')
           AS incomplete_same_session_observed,
       count(*) FILTER (WHERE NOT complete_window AND observed_outcome = 'FOLLOWUP')
           AS incomplete_followup_observed,
       count(*) FILTER (WHERE NOT complete_window AND observed_outcome = 'NONE_OBSERVED')
           AS incomplete_no_purchase_observed,
       count(*) FILTER (WHERE late_same_session_purchase) AS late_same_session_purchase_pairs
FROM cart_ledger;
