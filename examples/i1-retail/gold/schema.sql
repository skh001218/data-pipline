-- Install once in the Dev-owned mart database using its migration role.
CREATE SCHEMA retail_gold_ctl;
CREATE SCHEMA retail_gold_work;
CREATE SCHEMA gold_online_retail_ii;

CREATE TABLE retail_gold_ctl.approval (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    approval_sha256 text NOT NULL
);
CREATE FUNCTION retail_gold_ctl.locked_approval() RETURNS text
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT approval_sha256 FROM retail_gold_ctl.approval WHERE singleton FOR SHARE
$$;
REVOKE ALL ON FUNCTION retail_gold_ctl.locked_approval() FROM PUBLIC;

CREATE TABLE retail_gold_ctl.head (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    version bigint NOT NULL DEFAULT 0,
    receipt jsonb NOT NULL DEFAULT '{}'
);
INSERT INTO retail_gold_ctl.head DEFAULT VALUES;

CREATE TABLE retail_gold_work.run (
    generation text PRIMARY KEY,
    pin jsonb NOT NULL,
    pin_hash text NOT NULL,
    base_version bigint NOT NULL,
    phase text NOT NULL,
    impact jsonb,
    candidate_sha256 text,
    quality jsonb,
    publication jsonb
);
CREATE TABLE retail_gold_work.silver (
    generation text NOT NULL REFERENCES retail_gold_work.run ON DELETE CASCADE,
    relation text NOT NULL,
    row_key text NOT NULL,
    payload text NOT NULL,
    PRIMARY KEY (generation, relation, row_key)
);
CREATE TABLE retail_gold_work.customer_versions (
    generation text NOT NULL REFERENCES retail_gold_work.run ON DELETE CASCADE,
    customer_id text NOT NULL,
    tier text NOT NULL,
    valid_from timestamptz NOT NULL,
    valid_to timestamptz,
    data_origin text NOT NULL CHECK (data_origin = 'simulated_change'),
    PRIMARY KEY (generation, customer_id, valid_from),
    CHECK (valid_to IS NULL OR valid_from < valid_to)
);
CREATE TABLE retail_gold_work.candidate (
    generation text NOT NULL REFERENCES retail_gold_work.run ON DELETE CASCADE,
    model text NOT NULL,
    row_key text NOT NULL,
    value jsonb NOT NULL,
    PRIMARY KEY (generation, model, row_key)
);
CREATE TABLE retail_gold_ctl.publication (
    version bigint PRIMARY KEY,
    generation text NOT NULL UNIQUE,
    receipt jsonb NOT NULL
);
CREATE TABLE retail_gold_ctl.applied_key (
    version bigint NOT NULL REFERENCES retail_gold_ctl.publication,
    model text NOT NULL,
    row_key text NOT NULL,
    PRIMARY KEY (version, model, row_key)
);
CREATE TABLE retail_gold_ctl.daily_close (
    close_day date NOT NULL,
    approval_sha256 text NOT NULL,
    version bigint NOT NULL REFERENCES retail_gold_ctl.publication,
    receipt jsonb NOT NULL,
    PRIMARY KEY (close_day, approval_sha256, version)
);
CREATE TABLE retail_gold_ctl.outbox (
    close_day date NOT NULL,
    version bigint NOT NULL,
    receipt jsonb NOT NULL,
    PRIMARY KEY (close_day, version)
);

CREATE TABLE gold_online_retail_ii.rows (
    model text NOT NULL,
    row_key text NOT NULL,
    value jsonb NOT NULL,
    PRIMARY KEY (model, row_key)
);
CREATE VIEW gold_online_retail_ii.daily_sales AS
SELECT row_key::date AS business_date, (value->>0)::bigint AS lines,
       (value->>1)::bigint AS cancel_lines, (value->>2)::numeric AS net_amount,
       (value->>3)::numeric AS cancel_amount, (value->>4)::bigint AS normal_orders
FROM gold_online_retail_ii.rows WHERE model = 'daily_sales';
CREATE VIEW gold_online_retail_ii.order_tier AS
SELECT row_key AS order_id, (value->>0)::timestamptz AS paid_at,
       value->>1 AS tier, (value->>2)::timestamptz AS valid_from,
       (value->>3)::timestamptz AS valid_to, value->>4 AS invoice_data_origin,
       value->>5 AS tier_data_origin, value->>6 AS data_origin
FROM gold_online_retail_ii.rows WHERE model = 'order_tier';
CREATE VIEW gold_online_retail_ii.orders_by_tier AS
SELECT row_key AS tier, (value->>0)::bigint AS order_count, value->>1 AS data_origin
FROM gold_online_retail_ii.rows WHERE model = 'orders_by_tier';
