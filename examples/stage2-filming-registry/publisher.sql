-- Run after registry provisioning, before enabling publication.
-- Supply gold_schema and writer_role as psql variables.
\set ON_ERROR_STOP on

BEGIN;
SET LOCAL search_path = pg_catalog;

GRANT USAGE, CREATE ON SCHEMA :"gold_schema" TO :"writer_role";
GRANT SELECT, INSERT ON TABLE :"gold_schema".mart_registry TO :"writer_role";
GRANT UPDATE (current_version, published_at) ON TABLE :"gold_schema".mart_registry TO :"writer_role";

-- The writer creates and owns its mart tables. The operator owns the schema
-- and registry. Check effective access, including inherited and PUBLIC grants.
SELECT NOT writer.rolsuper
    AND NOT writer.rolcreaterole
    AND NOT writer.rolcreatedb
    AND NOT writer.rolreplication
    AND NOT writer.rolbypassrls
    AND NOT has_database_privilege(writer.oid, current_database(), 'CREATE')
    AND NOT pg_has_role(writer.oid, ns.nspowner, 'MEMBER')
    AND NOT pg_has_role(writer.oid, registry.relowner, 'MEMBER')
    AND has_schema_privilege(writer.oid, ns.oid, 'USAGE')
    AND has_schema_privilege(writer.oid, ns.oid, 'CREATE')
    AND NOT has_schema_privilege(writer.oid, ns.oid, 'USAGE WITH GRANT OPTION, CREATE WITH GRANT OPTION')
    AND has_table_privilege(writer.oid, registry.oid, 'SELECT')
    AND has_table_privilege(writer.oid, registry.oid, 'INSERT')
    AND has_column_privilege(writer.oid, registry.oid, 'current_version', 'UPDATE')
    AND has_column_privilege(writer.oid, registry.oid, 'published_at', 'UPDATE')
    AND NOT has_table_privilege(writer.oid, registry.oid, 'DELETE, TRUNCATE, TRIGGER')
    AND NOT has_any_column_privilege(
        writer.oid, registry.oid,
        'REFERENCES, SELECT WITH GRANT OPTION, INSERT WITH GRANT OPTION, UPDATE WITH GRANT OPTION'
    )
    AND NOT EXISTS (
        SELECT 1
        FROM pg_attribute AS column_info
        WHERE column_info.attrelid = registry.oid
          AND column_info.attnum > 0
          AND NOT column_info.attisdropped
          AND column_info.attname NOT IN ('current_version', 'published_at')
          AND has_column_privilege(writer.oid, registry.oid, column_info.attnum, 'UPDATE')
    )
    AND NOT CASE WHEN current_setting('server_version_num')::integer >= 170000
        THEN has_table_privilege(writer.oid, registry.oid, 'MAINTAIN')
        ELSE false
    END
    AND NOT EXISTS (
        SELECT 1
        FROM pg_namespace AS other
        WHERE other.oid <> ns.oid
          AND other.nspname !~ '^pg_(toast_)?temp_[0-9]+$'
          AND has_schema_privilege(writer.oid, other.oid, 'CREATE')
    )
    AND NOT EXISTS (
        SELECT 1
        FROM pg_namespace AS other
        JOIN pg_class AS relation ON relation.relnamespace = other.oid
        WHERE other.oid <> ns.oid
          AND other.nspname <> 'information_schema'
          AND other.nspname !~ '^pg_'
          AND CASE
              WHEN relation.relkind IN ('r', 'p', 'v', 'm', 'f') THEN
                  has_any_column_privilege(writer.oid, relation.oid, 'SELECT, INSERT, UPDATE, REFERENCES')
                  OR has_table_privilege(writer.oid, relation.oid, 'DELETE, TRUNCATE, TRIGGER')
                  OR CASE WHEN current_setting('server_version_num')::integer >= 170000
                      THEN has_table_privilege(writer.oid, relation.oid, 'MAINTAIN')
                      ELSE false
                  END
              WHEN relation.relkind = 'S' THEN
                  has_sequence_privilege(writer.oid, relation.oid, 'USAGE, SELECT, UPDATE')
              ELSE false
          END
    ) AS writer_grants_ok
FROM pg_roles AS writer
JOIN pg_namespace AS ns ON ns.nspname = :'gold_schema'
JOIN pg_class AS registry
    ON registry.relnamespace = ns.oid AND registry.relname = 'mart_registry'
    AND registry.relkind = 'r'
WHERE writer.rolname = :'writer_role'
\gset

\if :writer_grants_ok
COMMIT;
\else
DO $$ BEGIN
    RAISE EXCEPTION 'Stage 2 publisher preflight failed; check role attributes, ownership, memberships and effective grants in this database';
END $$;
\endif
