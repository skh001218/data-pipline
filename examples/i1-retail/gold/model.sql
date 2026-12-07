-- The connection installs transaction-local pg_temp orders/items/products views.
INSERT INTO retail_gold_work.candidate (generation, model, row_key, value)
SELECT %(generation)s, 'daily_sales', to_char(day, 'YYYY-MM-DD'),
       jsonb_build_array(count(*), count(*) FILTER (WHERE action = 'cancel'),
           sum(quantity * unit_price),
           coalesce(sum(quantity * unit_price) FILTER (WHERE action = 'cancel'), 0),
           count(DISTINCT order_id) FILTER (WHERE action = 'sale'))
FROM pg_temp.items
GROUP BY day

UNION ALL

SELECT %(generation)s, 'order_tier', o.order_id,
       jsonb_build_array(o.paid_at, coalesce(d.tier, 'unknown'),
          d.valid_from, d.valid_to, o.origin, d.data_origin, 'simulated_change')
FROM pg_temp.orders o
LEFT JOIN retail_gold_work.customer_versions d
    ON d.generation = %(generation)s AND d.customer_id = o.customer_id
    AND d.valid_from <= o.paid_at AND (d.valid_to IS NULL OR o.paid_at < d.valid_to)
WHERE o.action = 'sale';
