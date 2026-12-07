-- Synthetic R6 fixture for a fresh, dedicated local database only.
-- The final row is evidence the provisional-only adapter cannot expose it.
-- Keep both physical revisions until the verifier has compared the FINAL read.
SYSTEM STOP MERGES rt.window_revisions;
SET optimize_on_insert=0;
INSERT INTO rt.window_revisions VALUES
('events_1m', 1704067200000, 1704067260000, 'view', 1, '{"count":1}', 'provisional', 1704067201000, 'r3-v1'),
('events_1m', 1704067200000, 1704067260000, 'view', 6, '{"count":2}', 'provisional', 1704067206000, 'r3-v1'),
('events_1m', 1704067200000, 1704067260000, 'purchase', 7, '{"count":1}', 'provisional', 1704067207000, 'r3-v1'),
('revenue_1m', 1704067200000, 1704067260000, 'electronics', 7, '{"purchase_count":1,"revenue":"12.34"}', 'provisional', 1704067207000, 'r3-v1'),
('active_users_5m', 1704067200000, 1704067500000, '', 7, '{"count":2}', 'provisional', 1704067207000, 'r3-v1'),
('top_products_5m', 1704067200000, 1704067500000, '', 7, '{"products":[{"product_id":42,"purchase_count":1}]}', 'provisional', 1704067207000, 'r3-v1'),
('events_1m', 1704067260000, 1704067320000, 'view', 13, '{"count":99}', 'final', 1704067269000, 'batch-test-only');

-- Preset the exact query bounds so readonly=1 accepts unchanged SETTINGS.
CREATE USER rt_readonly IDENTIFIED WITH no_password SETTINGS readonly=1,
    max_execution_time=10, timeout_before_checking_execution_speed=0,
    max_result_rows=1000, result_overflow_mode='throw';
GRANT SELECT ON rt.events_1m TO rt_readonly;
GRANT SELECT ON rt.revenue_1m TO rt_readonly;
GRANT SELECT ON rt.active_users_5m TO rt_readonly;
GRANT SELECT ON rt.top_products_5m TO rt_readonly;
-- These existing R4 views are invoker-security, so the reader also needs the backing table.
GRANT SELECT ON rt.window_revisions TO rt_readonly;
