CREATE SCHEMA retail;
CREATE SCHEMA retail_source_admin;

CREATE TABLE retail.orders (
    order_id text PRIMARY KEY,
    customer_id text,
    created_at timestamptz NOT NULL,
    paid_at timestamptz,
    action text NOT NULL CHECK (action IN ('sale', 'cancel')),
    data_origin text NOT NULL DEFAULT 'real' CHECK (data_origin = 'real'),
    CHECK ((action = 'sale' AND paid_at IS NOT NULL AND paid_at = created_at)
           OR (action = 'cancel' AND paid_at IS NULL))
);

CREATE TABLE retail.products (
    product_id text PRIMARY KEY
);

CREATE TABLE retail.customers (
    customer_id text PRIMARY KEY,
    tier text,
    data_origin text NOT NULL DEFAULT 'real',
    CHECK ((data_origin = 'real' AND tier IS NULL) OR
           (data_origin = 'simulated_change' AND tier IS NOT NULL))
);

ALTER TABLE retail.customers REPLICA IDENTITY FULL;

CREATE TABLE retail.order_items (
    order_id text NOT NULL REFERENCES retail.orders (order_id),
    line_no bigint NOT NULL CHECK (line_no > 0),
    event_id text NOT NULL UNIQUE,
    product_id text NOT NULL REFERENCES retail.products (product_id),
    customer_id text,
    created_at timestamptz NOT NULL,
    event_date date NOT NULL,
    action text NOT NULL CHECK (action IN ('sale', 'cancel')),
    quantity numeric NOT NULL,
    unit_price numeric NOT NULL,
    description text,
    country text,
    sheet_name text NOT NULL,
    xlsx_row integer NOT NULL CHECK (xlsx_row > 1),
    data_origin text NOT NULL DEFAULT 'real' CHECK (data_origin = 'real'),
    PRIMARY KEY (order_id, line_no)
);

CREATE TABLE retail_source_admin.load_receipt (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    source_sha256 text NOT NULL,
    receipt jsonb NOT NULL
);

CREATE TABLE retail_source_admin.simulation_subjects (
    ordinal integer PRIMARY KEY,
    customer_id text NOT NULL UNIQUE
);

CREATE TABLE retail_source_admin.simulation_changes (
    step integer PRIMARY KEY,
    customer_id text NOT NULL,
    op text NOT NULL CHECK (op IN ('UPDATE', 'DELETE')),
    tier text,
    xid text NOT NULL,
    data_origin text NOT NULL CHECK (data_origin = 'simulated_change'),
    committed_at timestamptz,
    CHECK ((op = 'UPDATE' AND tier IS NOT NULL) OR (op = 'DELETE' AND tier IS NULL))
);
