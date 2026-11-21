-- 기준 범위는 final 세션으로 설정한 상태에서 조회한다.
CREATE TEMP VIEW rfm_values AS
SELECT user_key,
       date_diff('second', max(order_ts), o.end_date) // 86400 AS recency,
       count(*) AS frequency,
       sum(known_price_sum) AS monetary
FROM order_ledger
CROSS JOIN observation o
GROUP BY user_key, o.end_date;

CREATE TEMP MACRO draft_rfm_score(pr) AS (1 + least(4, floor(pr * 5)::INTEGER));

CREATE TEMP VIEW rfm_scored AS
SELECT recency, frequency, monetary,
       draft_rfm_score(percent_rank() OVER (ORDER BY recency DESC)) AS r_score,
       draft_rfm_score(percent_rank() OVER (ORDER BY frequency)) AS f_score,
       -- 알려진 가격이 한 건도 없는 사용자는 M 점수 집합에서 제외한다.
       CASE WHEN monetary IS NOT NULL THEN draft_rfm_score(percent_rank() OVER (
           PARTITION BY monetary IS NULL ORDER BY monetary
       )) END AS m_score
FROM rfm_values;

CREATE TEMP VIEW report_rfm_scores AS
WITH metrics AS (
    SELECT 'R' AS metric, recency AS metric_value, r_score AS score FROM rfm_scored
    UNION ALL
    SELECT 'F', frequency, f_score FROM rfm_scored
    UNION ALL
    SELECT 'M', monetary, m_score FROM rfm_scored
)
SELECT metric, metric_value, score, count(*) AS buyers
FROM metrics
GROUP BY metric, metric_value, score
ORDER BY metric, metric_value NULLS LAST;

CREATE TEMP VIEW report_rfm_population AS
WITH observed_users AS (
    SELECT DISTINCT user_key FROM session_rollup
)
SELECT count(v.user_key) AS buyers,
       count(*) FILTER (WHERE v.user_key IS NULL) AS nonbuyers,
       count(*) FILTER (WHERE v.user_key IS NOT NULL AND v.monetary IS NULL) AS buyers_without_known_price
FROM observed_users u LEFT JOIN rfm_values v USING (user_key);

CREATE TEMP VIEW report_rfm_policy AS
SELECT 'metrics-definition-v1-draft' AS score_rule_version,
       'UNKNOWN' AS f_boundaries, 'UNKNOWN' AS segment_boundaries;
