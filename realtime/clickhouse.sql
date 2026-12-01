CREATE DATABASE IF NOT EXISTS rt;

-- A revision is the maximum Kafka offset contributing to the row. Offsets
-- are comparable within the single input partition used by this job.
-- Replays can write the same revision again. Query the FINAL views to read
-- one winning revision per (metric, window_start, dimension).
-- Window boundaries and updated_at (maximum received_at) are UTC epoch ms.
CREATE TABLE IF NOT EXISTS rt.window_revisions
(
    metric LowCardinality(String),
    window_start UInt64,
    window_end UInt64,
    dimension String,
    revision UInt64,
    result String,
    status LowCardinality(String),
    updated_at UInt64,
    job_version LowCardinality(String)
)
ENGINE = ReplacingMergeTree(revision)
ORDER BY (metric, window_start, dimension);

CREATE VIEW IF NOT EXISTS rt.events_1m AS
SELECT * EXCEPT(metric) FROM rt.window_revisions FINAL WHERE metric = 'events_1m';
CREATE VIEW IF NOT EXISTS rt.revenue_1m AS
SELECT * EXCEPT(metric) FROM rt.window_revisions FINAL WHERE metric = 'revenue_1m';
CREATE VIEW IF NOT EXISTS rt.active_users_5m AS
SELECT * EXCEPT(metric) FROM rt.window_revisions FINAL WHERE metric = 'active_users_5m';
CREATE VIEW IF NOT EXISTS rt.top_products_5m AS
SELECT * EXCEPT(metric) FROM rt.window_revisions FINAL WHERE metric = 'top_products_5m';
