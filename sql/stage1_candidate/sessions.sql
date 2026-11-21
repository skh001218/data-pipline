-- 비격리 관측 이벤트가 있는 세션을 집계한다.
CREATE TEMP VIEW session_rollup AS
SELECT session_key, user_key, session_start_ts,
       bool_or(event_type = 'view') AS has_view,
       bool_or(event_type = 'purchase') AS has_purchase
FROM eligible_events
GROUP BY session_key, user_key, session_start_ts;

-- 요일은 ISO 요일(월요일 1, 일요일 7)을 쓴다.
CREATE TEMP VIEW session_aggregates AS
WITH session_dimensions AS (
    SELECT session_start_ts::DATE AS session_start_date,
           isodow(session_start_ts) AS utc_weekday, hour(session_start_ts) AS utc_hour,
           has_purchase, has_view
    FROM session_rollup
)
SELECT session_start_date, utc_weekday, utc_hour, count(*) AS valid_sessions,
       draft_ratio(count(*) FILTER (WHERE has_purchase), count(*)) AS purchase_session_rate,
       draft_ratio(count(*) FILTER (WHERE has_view AND has_purchase),
                   count(*) FILTER (WHERE has_view)) AS view_session_purchase_rate,
       draft_ratio(count(*) FILTER (WHERE NOT has_view AND has_purchase),
                   count(*) FILTER (WHERE has_purchase), true) AS viewless_purchase_session_rate
FROM session_dimensions
GROUP BY GROUPING SETS ((), (session_start_date), (utc_weekday, utc_hour));

CREATE TEMP VIEW report_sessions AS
SELECT * EXCLUDE (session_start_date, utc_weekday, utc_hour)
FROM session_aggregates
WHERE session_start_date IS NULL AND utc_weekday IS NULL;

CREATE TEMP VIEW report_sessions_by_start_day AS
SELECT * EXCLUDE (utc_weekday, utc_hour)
FROM session_aggregates
WHERE session_start_date IS NOT NULL
ORDER BY session_start_date;

CREATE TEMP VIEW report_sessions_by_utc_start_time AS
SELECT * EXCLUDE (session_start_date)
FROM session_aggregates
WHERE utc_weekday IS NOT NULL
ORDER BY utc_weekday, utc_hour;

CREATE TEMP VIEW report_category_reach AS
WITH reached AS (
    SELECT session_key, category_id, bool_or(event_type = 'view') AS viewed,
           bool_or(event_type = 'cart') AS carted, bool_or(event_type = 'purchase') AS purchased
    FROM eligible_events
    WHERE product_id IS NOT NULL AND category_id IS NOT NULL
      AND event_type IN ('view', 'cart', 'purchase')
    GROUP BY session_key, category_id
)
SELECT category_id,
       count(*) FILTER (WHERE viewed) AS view_pairs,
       count(*) FILTER (WHERE carted) AS cart_pairs,
       count(*) FILTER (WHERE purchased) AS purchase_pairs,
       draft_ratio(count(*) FILTER (WHERE viewed AND purchased),
                   count(*) FILTER (WHERE viewed)) AS view_session_purchase_rate
FROM reached
GROUP BY category_id
ORDER BY category_id;

CREATE TEMP VIEW first_views AS
SELECT session_key, product_id, min(event_ts) AS first_view_ts
FROM eligible_events
WHERE product_id IS NOT NULL AND event_type = 'view'
GROUP BY session_key, product_id;

CREATE TEMP VIEW report_ordered_product_funnel AS
WITH first_later_carts AS (
    SELECT v.session_key, v.product_id, min(e.event_ts) AS cart_ts
    FROM first_views v
    LEFT JOIN eligible_events e
      ON e.session_key = v.session_key AND e.product_id = v.product_id
     AND e.event_type = 'cart' AND e.event_ts > v.first_view_ts
    GROUP BY v.session_key, v.product_id
), reached AS (
    SELECT c.session_key, c.product_id, c.cart_ts, min(e.event_ts) AS purchase_ts
    FROM first_later_carts c
    LEFT JOIN eligible_events e
      ON e.session_key = c.session_key AND e.product_id = c.product_id
     AND e.event_type = 'purchase' AND e.event_ts > c.cart_ts
    GROUP BY c.session_key, c.product_id, c.cart_ts
)
SELECT count(*) AS view_pairs, count(cart_ts) AS cart_pairs, count(purchase_ts) AS purchase_pairs
FROM reached;

CREATE TEMP VIEW report_first_view_prices AS
WITH first_prices AS (
    SELECT v.session_key, v.product_id,
           count(DISTINCT e.price_at_event) AS distinct_prices,
           count(*) FILTER (WHERE e.price_at_event IS NULL) AS missing_prices,
           min(e.price_at_event) AS price_at_event
    FROM first_views v
    JOIN eligible_events e
      ON e.session_key = v.session_key AND e.product_id = v.product_id
     AND e.event_type = 'view' AND e.event_ts = v.first_view_ts
    GROUP BY v.session_key, v.product_id
), classified AS (
    SELECT CASE WHEN distinct_prices > 1 THEN 'CONFLICT'
                WHEN distinct_prices = 0 THEN 'MISSING'
                WHEN missing_prices > 0 THEN 'MIXED_MISSING'
                ELSE 'OBSERVED' END AS price_state,
           CASE WHEN price_state = 'OBSERVED' THEN price_at_event END AS price_at_event
    FROM first_prices
)
SELECT price_state, price_at_event, count(*) AS pairs
FROM classified
GROUP BY price_state, price_at_event
ORDER BY price_state, price_at_event;
