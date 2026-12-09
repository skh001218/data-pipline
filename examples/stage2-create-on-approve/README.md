# Stage 2 create on approval

Install this example for a known target in an enrolled source. An approved create publishes a physical mart table and registers its first release in the same transaction. Later approvals append versions to that table. The registry determines which version the service and Explorer serve.

## Provision and grant access

1. The operator establishes the exact `gold_<source_id>` schema and provisions its shared `stage2_mart_registry` table once with `provision_stage2_mart_registry(enrollment, connect=connect_operator)` from `nl_mart.stage2_dynamic_gold`. Use the enrolled source and its attested Silver identity. For Explorer discovery, use the operator-owned role `gold_<source_id>_owner` as owner of both the schema and registry. Leave the mart table name free for the first approved create.
2. Apply [explorer-reader.sql](explorer-reader.sql) as an operator authorized to grant schema and registry access and to change defaults for the exact publisher role. This single transaction grants schema `USAGE`, `SELECT` on the existing registry, and default `SELECT` for future tables created by that role in this schema. PostgreSQL applies the defaults of the role that actually issues `CREATE TABLE`, so use the same effective role in the writer connection. Defaults apply at creation time.
3. Apply [publisher.sql](publisher.sql) as an operator authorized to grant access to the schema and registry. It grants the publisher schema `USAGE, CREATE` and registry `SELECT, INSERT`. The publisher owns the mart tables it creates. Keep operator, reader and publisher credentials separate.
4. Enable the runtime after both scripts and the connection preflight succeed. Run the scripts again if needed with the same parameters. Each script rolls back its own grants if preflight fails.

From the repository root, set `OPERATOR_DSN` for the intended Gold database. Pass exact role and schema names as values without embedding SQL identifier quotes. The scripts quote identifiers through psql.

```bash
psql -X --dbname="$OPERATOR_DSN" \
  -v gold_schema=gold_src_0123456789abcdef01234567 -v reader_role=stage2_reader -v writer_role=stage2_writer \
  -f examples/stage2-create-on-approve/explorer-reader.sql
psql -X --dbname="$OPERATOR_DSN" \
  -v gold_schema=gold_src_0123456789abcdef01234567 -v writer_role=stage2_writer \
  -f examples/stage2-create-on-approve/publisher.sql
```

The privilege checks account for existing grants to `PUBLIC`, inherited grants, column grants and ownership. The reader check also inspects the publisher's global and schema-local table defaults. The publisher must have no elevated role attributes (`SUPERUSER`, `CREATEROLE`, `CREATEDB`, `REPLICATION`, `BYPASSRLS`), database `CREATE`, `CREATE` in other persistent schemas, or relation privileges such as `SELECT`, `INSERT`, `UPDATE`, or `DELETE` in other non-system schemas. Review access through roles either login can assume via `SET ROLE`, as well as grants on pre-existing objects. If a check fails, identify the exact grant or membership and use a dedicated role or correct that grant explicitly.

Check the actual connection identities and database for both runtime credentials with `SELECT session_user, current_user, current_database();`. Both roles need database `CONNECT`, which PostgreSQL grants to `PUBLIC` by default. Separately configure the server's `pg_hba.conf` allowlist for the intended database, runtime roles and client origins, accounting for earlier matching rules. These SQL scripts manage schema and relation privileges. Preserve existing access for other routes when adjusting role membership, database privileges or HBA.

## Bind the runtime

Use the existing [#452 public rendering patch](../stage2-public-slack/renderer.patch) followed by the [#455 category chart patch](../stage2-category-charts/renderer-charts.patch). The create-on-approval installation changes the trusted Gold binding and requires no third rendering patch. Export `open_gold` from the Python binding loaded by the Gateway. The helper accepts the existing #455 call `open_gold(enrollment, *, target, metric_id, category_column=None)` and requires those values to match the installed target.

The example uses the known category target `dm_daily_payment_by_product_type` for `game_demo.purchases` and a source ID in Explorer's `src_<24 lowercase hex digits>` format. Supply `attested_version` and `attested_silver_identity` from the approved source handoff. The connection factories return fresh idle psycopg connections to the same database as the exact reader and publisher roles.

```python
from nl_mart.local_publication import MartTarget
from nl_mart.stage2_dynamic_gold_binding import bind_stage2_dynamic_gold
from nl_mart.stage2_publication_binding import PublicationEnrollment, PublicationSource

source_id = "src_0123456789abcdef01234567"
enrollment = PublicationEnrollment(
    PublicationSource(source_id, attested_version, "game_demo.purchases", attested_silver_identity),
    gold_target=f"gold_{source_id}",
)
open_gold = bind_stage2_dynamic_gold(
    enrollment,
    target=MartTarget(source_id=source_id, name="dm_daily_payment_by_product_type"),
    metric_id="dm_daily_payment_by_product_type.total",
    connect_read=connect_reader,
    connect_write=connect_publisher,
    category_column="product_type",
)
```

The Gateway wraps the exported opener and passes it to `Stage2Service` with the matching target, metric and category configuration. The binder uses `create_stage2_dynamic_gold_store` to build the store without connecting. Registry provisioning is a separate operator step. Slack text, model output and callback parameters cannot select other identifiers or change the approved output shape. Use a separate trusted binding for a new target. For a daily sum without a category, use `category_column=None`. For a supported daily count target, pass the ordered tuple of approved output names as `measure_names` at bind time.

Explorer discovers the mart through the registry owned by the schema owner. It checks that the table the publisher created has the registered columns and that the reader can access them. Before the first successful approval, this target has no published version to display.

## Registry, tables and reads

There is one registry per Gold schema and one row per published mart version. `PRIMARY KEY (mart_name, version)` orders versions per mart, and `UNIQUE (mart_name, idempotency_key)` identifies retries within that mart. Each row contains the following fields.

| Fields | PostgreSQL type and meaning |
| --- | --- |
| `mart_name`, `table_name` | `text`, both the exact same identifier used for the physical table |
| `source_id`, `metric_id` | `text`, the enrolled source and fixed metric |
| `version` | `bigint`, the greatest version for the mart is current |
| `ref`, `checksum`, `idempotency_key` | `text`, the release reference, content digest and approval retry key |
| `source_stamp` | `text`, the legacy JSON array `[source version, relation, silver identity]` |
| `column_roles` | `jsonb` with exactly the keys `time`, `category` and `measures` |
| `data_as_of` | Nullable `timestamptz` source watermark |
| `category_policy_sha256` | Nullable `text` category policy digest |
| `published_at` | `timestamptz` publication timestamp |

Each physical mart has `version bigint` and `day date`. A sum uses `total numeric`. A category sum adds the registered source column as text, for example `product_type text`. Counts use the approved output names as physical columns with validated nonnegative integer counts stored as `numeric` or `bigint`. The role mappings are `{"time":"day","category":null,"measures":["total"]}` for a sum, `{"time":"day","category":"product_type","measures":["total"]}` for the example category sum, and `{"time":"day","category":null,"measures":["purchase_count","buyer_count"]}` for a count binding with those approved names.

`publish_and_register` serializes publication for the target, rechecks authorization, and commits any first table creation, version rows and registry row together. A denied or failed transaction rolls back the work. A duplicate idempotency key with matching inputs returns the original receipt, while reuse with different inputs conflicts. Retrying a superseded release may return its earlier receipt. The current version remains the highest registered version and prior physical rows are retained.

`Stage2Service` uses `read_committed` and `read_registered` to verify the current release identity. `read_rows`, `read_category_rows` and `read_data_as_of` check the requested receipt against the current registered release in the same SQL snapshot that supplies its data. Select the highest version for the known mart before checking enrollment, source stamp, metric and roles so a mismatched current release cannot fall back to an older one. The category methods also check the policy digest and `read_data_as_of` requires an explicit watermark. The category store exposes the category as `category` in its service row result while the physical column keeps its registered name.

Preserve the existing legacy store, tables, rows, grants and bindings. Keep its provisioning and serving paths in place. This example adds the registry and known dynamic marts alongside them. Reserve a distinct destination if the desired physical name already belongs to an existing relation.

## QA in a disposable database

- Before approval, verify that the registry exists, the new mart has no registered release, and its table is absent. Confirm reader access to the registry and absence of reader write or create privileges. Verify the writer has only the intended grants on the registry and cannot create objects in other persistent schemas.
- Approve a fixture category sum with `coins` totaling `5` on `2026-01-01`. Approve a second version with the same day and category totaling `12.50`. Check that the registry contains two versions and the mart retains the earlier rows. Reuse the first approval's idempotency key with its original inputs and confirm there is no new version and the current total remains `12.50`. A denied first publication should leave neither a mart table nor a registry row.
- In Explorer, confirm `dm_daily_payment_by_product_type` appears for the enrolled source and its preview shows version 2 with the `product_type` column.
- Run this sample as the reader after the second approval. Use the exact `source_stamp` text from the fixture enrollment. Expect one row with version `2`, category `coins` and total `12.50`.

```sql
\set gold_schema gold_src_0123456789abcdef01234567
\set mart_name dm_daily_payment_by_product_type
\set source_id src_0123456789abcdef01234567
\set metric_id dm_daily_payment_by_product_type.total
\set source_stamp '[1, "game_demo.purchases", "fixture-silver"]'

WITH current_release AS (
    SELECT version, table_name, source_id, metric_id, source_stamp, column_roles
    FROM :"gold_schema".stage2_mart_registry
    WHERE mart_name = :'mart_name'
    ORDER BY version DESC
    LIMIT 1
)
SELECT mart.version, mart.day, mart.product_type, mart.total
FROM current_release AS release
JOIN :"gold_schema".:"mart_name" AS mart ON mart.version = release.version
WHERE release.table_name = :'mart_name'
  AND release.source_id = :'source_id'
  AND release.metric_id = :'metric_id'
  AND release.source_stamp = :'source_stamp'
  AND release.column_roles = '{"time":"day","category":"product_type","measures":["total"]}'::jsonb
  AND mart.day = DATE '2026-01-01'
ORDER BY mart.day, mart.product_type;
```
