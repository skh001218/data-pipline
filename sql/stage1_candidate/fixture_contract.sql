-- 메모리 합성 자료의 입력 관계. 시각은 초 정밀도의 UTC다.
CREATE TEMP TABLE fixture_sessions (
    session_key VARCHAR PRIMARY KEY,
    user_key VARCHAR NOT NULL,
    session_state VARCHAR NOT NULL CHECK (
        session_state IN ('final', 'open', 'incomplete_at_boundary')
    ),
    session_start_ts TIMESTAMP NOT NULL
);

-- 합성 분석에서만 쓰는 키를 실제 입력 ID와 구분한다.
CREATE TEMP MACRO first_purchase_missing_category_key() AS '__missing_category_id__';

CREATE TEMP TABLE fixture_events (
    session_key VARCHAR NOT NULL REFERENCES fixture_sessions(session_key),
    event_ts TIMESTAMP NOT NULL,
    event_type VARCHAR NOT NULL,
    product_id VARCHAR,
    category_id VARCHAR,
    price_at_event DECIMAL(38, 12),
    quarantined BOOLEAN NOT NULL,
    category_code VARCHAR,
    CHECK (category_id <> first_purchase_missing_category_key())
);

CREATE TEMP TABLE observation (
    start_date DATE NOT NULL,
    end_date DATE NOT NULL
);

CREATE TEMP TABLE analysis_scope (include_nonfinal BOOLEAN NOT NULL);

-- 구매 세션 전체에서 조회 부재를 확인할 수 있도록 기준 fixture의 경계 잘림을 검사한다.
CREATE TEMP VIEW clipped_final_sessions AS
WITH observed_rows AS (
    SELECT s.session_key, s.session_start_ts < o.start_date AS starts_before_window,
           e.event_ts >= o.start_date AND e.event_ts < o.end_date AS inside_window
    FROM fixture_events e
    JOIN fixture_sessions s USING (session_key)
    CROSS JOIN observation o
    WHERE s.session_state = 'final' AND NOT e.quarantined
)
SELECT session_key
FROM observed_rows
GROUP BY session_key
HAVING bool_or(inside_window) AND (bool_or(starts_before_window) OR bool_or(NOT inside_window));

CREATE TEMP VIEW eligible_events AS
SELECT e.*, s.session_start_ts, s.user_key
FROM fixture_events e
JOIN fixture_sessions s USING (session_key)
CROSS JOIN observation o
CROSS JOIN analysis_scope a
WHERE (s.session_state = 'final' OR a.include_nonfinal)
  AND NOT e.quarantined
  AND e.event_ts >= o.start_date AND e.event_ts < o.end_date;

CREATE TEMP MACRO draft_ratio(n, d, defined_null := false) AS struct_pack(
    numerator := n,
    denominator := d,
    value := CASE WHEN d > 0 THEN n / d END,
    status := CASE WHEN d > 0 THEN 'CALCULATED'
                   WHEN defined_null THEN 'DEFINED_NULL'
                   ELSE 'PENDING_ZERO_DENOMINATOR' END
);
