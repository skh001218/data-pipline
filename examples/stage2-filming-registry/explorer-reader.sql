-- Run after registry provisioning, before the publisher creates any marts.
-- Supply gold_schema, reader_role, and writer_role as psql variables.
\set ON_ERROR_STOP on

BEGIN;
SET LOCAL search_path = pg_catalog;

GRANT USAGE ON SCHEMA :"gold_schema" TO :"reader_role";
ALTER DEFAULT PRIVILEGES FOR ROLE :"writer_role" IN SCHEMA :"gold_schema"
    GRANT SELECT ON TABLES TO :"reader_role";
GRANT SELECT ON TABLE :"gold_schema".mart_registry TO :"reader_role";

-- Evaluate the resulting permissions, including inherited and PUBLIC grants,
-- before committing. Only the writer's defaults apply to the new mart tables.
SELECT NOT reader.rolsuper
    AND NOT pg_has_role(reader.oid, writer.oid, 'MEMBER')
    AND NOT pg_has_role(reader.oid, ns.nspowner, 'MEMBER')
    AND NOT pg_has_role(reader.oid, registry.relowner, 'MEMBER')
    AND has_schema_privilege(reader.oid, ns.oid, 'USAGE')
    AND NOT has_schema_privilege(reader.oid, ns.oid, 'CREATE, USAGE WITH GRANT OPTION')
    AND has_table_privilege(reader.oid, registry.oid, 'SELECT')
    AND NOT has_table_privilege(reader.oid, registry.oid, 'DELETE, TRUNCATE, TRIGGER')
    AND NOT has_any_column_privilege(
        reader.oid, registry.oid, 'INSERT, UPDATE, REFERENCES, SELECT WITH GRANT OPTION'
    )
    AND NOT CASE WHEN current_setting('server_version_num')::integer >= 170000
        THEN has_table_privilege(reader.oid, registry.oid, 'MAINTAIN')
        ELSE false
    END
    AND EXISTS (
        SELECT 1
        FROM pg_default_acl AS defaults
        CROSS JOIN LATERAL aclexplode(defaults.defaclacl) AS acl
        WHERE defaults.defaclrole = writer.oid
          AND defaults.defaclnamespace = ns.oid
          AND defaults.defaclobjtype = 'r'
          AND acl.grantee = reader.oid
          AND acl.privilege_type = 'SELECT'
          AND NOT acl.is_grantable
    )
    AND NOT EXISTS (
        SELECT 1
        FROM pg_default_acl AS defaults
        CROSS JOIN LATERAL aclexplode(defaults.defaclacl) AS acl
        WHERE defaults.defaclrole = writer.oid
          AND defaults.defaclnamespace IN (0, ns.oid)
          AND defaults.defaclobjtype = 'r'
          AND CASE WHEN acl.grantee = 0 THEN true
                   ELSE pg_has_role(reader.oid, acl.grantee, 'MEMBER')
              END
          AND (acl.privilege_type <> 'SELECT' OR acl.is_grantable)
    ) AS reader_grants_ok
FROM pg_roles AS reader
CROSS JOIN pg_roles AS writer
JOIN pg_namespace AS ns ON ns.nspname = :'gold_schema'
JOIN pg_class AS registry
    ON registry.relnamespace = ns.oid AND registry.relname = 'mart_registry'
    AND registry.relkind = 'r'
WHERE reader.rolname = :'reader_role' AND writer.rolname = :'writer_role'
\gset

\if :reader_grants_ok
COMMIT;
\else
DO $$ BEGIN
    RAISE EXCEPTION 'Explorer reader preflight failed; check ownership, role memberships and effective grants';
END $$;
\endif
