-- Run once as the owner of these three Retail tables in the owned DB.
BEGIN;
SET LOCAL lock_timeout = '5s';
LOCK TABLE retail.orders, retail.order_items, retail.products IN SHARE ROW EXCLUSIVE MODE;

CREATE SCHEMA retail_incremental;
REVOKE ALL ON SCHEMA retail_incremental FROM PUBLIC;

CREATE TABLE retail_incremental.position (
    singleton boolean PRIMARY KEY CHECK (singleton),
    stream_id uuid NOT NULL UNIQUE,
    high bigint NOT NULL CHECK (high >= 0)
);
INSERT INTO retail_incremental.position VALUES (true, pg_catalog.gen_random_uuid(), 0);

CREATE TABLE retail_incremental.journal (
    cursor_id bigint PRIMARY KEY CHECK (cursor_id > 0),
    transaction_id xid8 NOT NULL,
    source_table text NOT NULL CHECK (source_table IN ('orders', 'order_items', 'products')),
    operation text NOT NULL CHECK (operation IN ('INSERT', 'UPDATE', 'DELETE')),
    before_row jsonb,
    after_row jsonb,
    CHECK ((operation = 'INSERT' AND before_row IS NULL AND after_row IS NOT NULL)
        OR (operation = 'UPDATE' AND before_row IS NOT NULL AND after_row IS NOT NULL)
        OR (operation = 'DELETE' AND before_row IS NOT NULL AND after_row IS NULL))
);
CREATE INDEX journal_transaction_cursor ON retail_incremental.journal (transaction_id, cursor_id);

CREATE FUNCTION retail_incremental.serialize_writer() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog
AS $$
BEGIN
    IF TG_OP = 'TRUNCATE' THEN
        RAISE EXCEPTION 'Retail incremental requires row-level DELETE'
            USING ERRCODE = 'feature_not_supported';
    END IF;
    PERFORM 1 FROM retail_incremental.position WHERE singleton FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Retail incremental position missing';
    END IF;
    RETURN NULL;
END
$$;

CREATE FUNCTION retail_incremental.record_change() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog SET timezone = 'UTC'
AS $$
DECLARE
    before_image jsonb;
    after_image jsonb;
    next_id bigint;
BEGIN
    IF TG_OP <> 'INSERT' THEN
        before_image := to_jsonb(OLD);
    END IF;
    IF TG_OP <> 'DELETE' THEN
        after_image := to_jsonb(NEW);
    END IF;
    IF TG_OP = 'UPDATE' AND before_image::text = after_image::text THEN
        RETURN NULL;
    END IF;
    UPDATE retail_incremental.position SET high = high + 1 WHERE singleton
        RETURNING high INTO STRICT next_id;
    INSERT INTO retail_incremental.journal
        VALUES (next_id, pg_current_xact_id(), TG_TABLE_NAME, TG_OP, before_image, after_image);
    RETURN NULL;
END
$$;

REVOKE ALL ON FUNCTION retail_incremental.serialize_writer() FROM PUBLIC;
REVOKE ALL ON FUNCTION retail_incremental.record_change() FROM PUBLIC;

DO $$
DECLARE
    table_name text;
BEGIN
    FOREACH table_name IN ARRAY ARRAY['orders', 'order_items', 'products'] LOOP
        EXECUTE format(
            'CREATE TRIGGER i103_serialize BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
             ON retail.%I FOR EACH STATEMENT EXECUTE FUNCTION retail_incremental.serialize_writer()',
            table_name);
        EXECUTE format(
            'CREATE TRIGGER i103_record AFTER INSERT OR UPDATE OR DELETE
             ON retail.%I FOR EACH ROW EXECUTE FUNCTION retail_incremental.record_change()',
            table_name);
        EXECUTE format('ALTER TABLE retail.%I ENABLE ALWAYS TRIGGER i103_serialize', table_name);
        EXECUTE format('ALTER TABLE retail.%I ENABLE ALWAYS TRIGGER i103_record', table_name);
    END LOOP;
END
$$;
COMMIT;
