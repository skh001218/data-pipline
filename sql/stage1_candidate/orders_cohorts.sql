-- 주문은 구매 세션 한 개이며 시각은 해당 세션의 첫 purchase다.
CREATE TEMP VIEW order_ledger AS
SELECT session_key, user_key, min(event_ts) AS order_ts,
       count(*) AS purchase_event_rows, count(price_at_event) AS known_price_rows,
       sum(price_at_event) AS known_price_sum
FROM eligible_events
WHERE event_type = 'purchase'
GROUP BY session_key, user_key;

CREATE TEMP VIEW ranked_orders AS
SELECT *, row_number() OVER (PARTITION BY user_key ORDER BY order_ts, session_key) AS order_number
FROM order_ledger;

CREATE TEMP VIEW first_orders AS
SELECT user_key, session_key, order_ts, known_price_rows,
       date_trunc('month', order_ts)::DATE AS cohort_month
FROM ranked_orders
WHERE order_number = 1;

CREATE TEMP VIEW report_orders AS
SELECT count(*) AS order_count,
       coalesce(sum(purchase_event_rows), 0) AS purchase_event_rows,
       coalesce(sum(known_price_rows), 0) AS known_price_rows,
       sum(known_price_sum) AS known_price_sum,
       count(DISTINCT user_key) AS observed_new_buyers
FROM order_ledger;

-- 원래 ID와 code를 보존하고 첫 주문 구매 분석에만 결측 ID 키를 부여한다.
CREATE TEMP VIEW first_purchase_category_events AS
SELECT f.user_key, e.category_id, e.category_code, e.price_at_event,
       coalesce(e.category_id, first_purchase_missing_category_key()) AS category_key,
       e.category_id IS NULL AS category_id_missing
FROM first_orders f
JOIN eligible_events e USING (session_key)
WHERE e.event_type = 'purchase';

CREATE TEMP VIEW first_purchase_category_candidates AS
SELECT user_key, category_id, category_key, category_id_missing,
       sum(price_at_event) AS purchase_price_sum
FROM first_purchase_category_events
WHERE price_at_event IS NOT NULL
GROUP BY user_key, category_id, category_key, category_id_missing;

CREATE TEMP VIEW first_purchase_category_choice AS
SELECT user_key, category_id, category_key, category_id_missing
FROM first_purchase_category_candidates
-- 금액 동률에서만 알려진 ID가 결측 그룹보다 우선한다.
QUALIFY row_number() OVER (
    PARTITION BY user_key ORDER BY purchase_price_sum DESC, category_id_missing, category_id
) = 1;

CREATE TEMP VIEW report_first_purchase_category AS
SELECT category_id, category_key, category_id_missing, count(*) AS buyers
FROM first_purchase_category_choice
GROUP BY category_id, category_key, category_id_missing
ORDER BY category_id_missing, category_key;

-- 같은 ID에서 관측된 여러 code는 각각 보이며 대표값을 고르지 않는다.
CREATE TEMP VIEW report_first_purchase_category_code_observations AS
SELECT category_key, category_id_missing, category_code,
       coalesce(category_code, 'unknown') AS category_code_display, count(*) AS purchase_rows
FROM first_purchase_category_events
GROUP BY category_key, category_id_missing, category_code
ORDER BY category_id_missing, category_key, category_code NULLS LAST;

CREATE TEMP VIEW report_first_purchase_category_diagnostics AS
WITH buyer_counts AS (
    SELECT count(c.user_key) AS compared_buyers,
           count(*) FILTER (WHERE c.user_key IS NULL) AS pending_buyers,
           count(*) FILTER (WHERE f.known_price_rows = 0) AS all_prices_missing_buyers
    FROM first_orders f LEFT JOIN first_purchase_category_choice c USING (user_key)
), missing_id AS (
    SELECT count(*) AS missing_category_id_purchase_rows,
           count(price_at_event) AS missing_category_id_known_price_rows,
           sum(price_at_event) AS missing_category_id_known_price_sum
    FROM first_purchase_category_events
    WHERE category_id_missing
)
SELECT * FROM buyer_counts CROSS JOIN missing_id;

CREATE TEMP VIEW report_cohort_retention AS
WITH cohort_sizes AS (
    SELECT cohort_month, count(*) AS buyers FROM first_orders GROUP BY cohort_month
), complete_months AS (
    SELECT c.cohort_month, c.buyers, m.activity_month::DATE AS activity_month
    FROM cohort_sizes c
    CROSS JOIN observation o
    CROSS JOIN LATERAL generate_series(
        c.cohort_month + INTERVAL '1 month', o.end_date, INTERVAL '1 month'
    ) m(activity_month)
    WHERE m.activity_month >= o.start_date
      AND m.activity_month + INTERVAL '1 month' <= o.end_date
), repeaters AS (
    SELECT f.cohort_month, date_trunc('month', r.order_ts)::DATE AS activity_month,
           count(DISTINCT r.user_key) AS buyers
    FROM first_orders f JOIN ranked_orders r USING (user_key)
    WHERE r.order_number > 1
    GROUP BY f.cohort_month, activity_month
)
SELECT c.cohort_month, c.activity_month,
       date_diff('month', c.cohort_month, c.activity_month) AS elapsed_month,
       draft_ratio(coalesce(r.buyers, 0), c.buyers) AS retention_rate
FROM complete_months c LEFT JOIN repeaters r USING (cohort_month, activity_month)
ORDER BY c.cohort_month, c.activity_month;

CREATE TEMP TABLE tracking_config (tracking_days BIGINT NOT NULL CHECK (tracking_days > 0));

CREATE TEMP VIEW report_fixed_tracking AS
WITH buyer_windows AS (
    SELECT f.user_key,
           date_diff('second', f.order_ts, o.end_date) > t.tracking_days::HUGEINT * 86400 AS complete_window,
           date_diff('second', f.order_ts, r.order_ts) <= t.tracking_days::HUGEINT * 86400 AS repeated
    FROM first_orders f
    LEFT JOIN ranked_orders r ON r.user_key = f.user_key AND r.order_number = 2
    CROSS JOIN observation o
    CROSS JOIN tracking_config t
)
SELECT t.tracking_days,
       draft_ratio(count(b.user_key) FILTER (WHERE complete_window AND repeated),
                   count(b.user_key) FILTER (WHERE complete_window)) AS repurchase_rate,
       count(b.user_key) FILTER (WHERE NOT complete_window) AS outside_complete_window_buyers
FROM tracking_config t LEFT JOIN buyer_windows b ON true
GROUP BY t.tracking_days;
