# Stage 2 filming registry

This example grants Gold access for the game purchase mart `dm_daily_payment_by_product_type`. The first successful approval creates the mart table and publishes version 1. Later approvals append rows and advance the same registry row.

## Public layout

Each source has a dedicated `gold_<source_id>.mart_registry` with one row per published mart.

| Column | PostgreSQL type | Game value |
| --- | --- | --- |
| `mart_name` | `text PRIMARY KEY` | `dm_daily_payment_by_product_type` |
| `table_name` | `text` | `dm_daily_payment_by_product_type` |
| `time_column` | `text` | `day` |
| `category_column` | Nullable `text` | `category` |
| `metric_column` | `text` | `total` |
| `metric_unit` | `text` | `원` |
| `source_ref` | `text` | Plain text `game_demo.purchases` |
| `current_version` | `integer` | Starts at `1` |
| `published_at` | `timestamptz` | Timestamp of the current publication |

The category mart lives in the same schema under its exact mart name. Its columns are `version integer`, `day date`, `category text` and `total numeric`, with `PRIMARY KEY (version, day, category)`. The primary key makes physical `category` implicitly `NOT NULL` even though the registry's category role is nullable. The existing `product_type` source category maps to the Gold column `category`.

## Operator setup and ACL checks

1. Establish the exact `gold_<source_id>` schema for the attested enrollment. Use `provision_stage2_filming_registry` from `nl_mart.stage2_filming_gold` with the operator connection to provision the registry. Keep the schema and registry operator-owned, and reserve the mart name for approval.
2. Run [explorer-reader.sql](explorer-reader.sql) before the first publication. It grants reader `USAGE` on the schema, registry `SELECT`, and default `SELECT` on future tables created in the schema by the exact publisher role. The operator must be able to grant access and set that role's default ACLs. PostgreSQL applies the defaults of the effective role issuing `CREATE TABLE`.
3. Run [publisher.sql](publisher.sql). It grants publisher `USAGE, CREATE` on the schema, registry `SELECT, INSERT`, and registry `UPDATE` on `current_version` and `published_at`. The publisher owns the mart tables it creates.

Supply the connection and exact identifiers through local configuration. The scripts quote identifiers through psql.

```bash
psql -X --dbname="$OPERATOR_DSN" \
  -v gold_schema="$GOLD_SCHEMA" -v reader_role="$READER_ROLE" -v writer_role="$WRITER_ROLE" \
  -f examples/stage2-filming-registry/explorer-reader.sql
psql -X --dbname="$OPERATOR_DSN" \
  -v gold_schema="$GOLD_SCHEMA" -v writer_role="$WRITER_ROLE" \
  -f examples/stage2-filming-registry/publisher.sql
```

Each script commits its grants only after its scoped preflight passes. The checks account for ownership, inherited and `PUBLIC` access, column grants, and grant options. The publisher preflight rejects elevated role attributes, database `CREATE`, `CREATE` in other persistent schemas, and relation privileges in other application schemas, following #458. The reader preflight checks schema and registry access and inspects both global and schema-local publisher defaults.

Use psql's `\dn+`, `\dp`, and `\ddp` to inspect the schema ACL, registry table and column ACLs, and the writer's default table ACL. After the first approval, `\dp` also shows the reader's `SELECT` on the writer-owned mart. Verify `session_user`, `current_user` and `current_database()` through both configured runtime connections and review access through roles they can assume. Use distinct operator, publisher and reader credentials.

## Runtime binding and approval

Use `bind_stage2_filming_gold` from `nl_mart.stage2_filming_gold_binding` in the trusted Gateway binding and export its `open_gold`. The runtime checkout must supply this binder and the operator provisioning function. Bind the exact enrolled source, the mart `dm_daily_payment_by_product_type`, the metric `dm_daily_payment_by_product_type.total`, the approved source category `product_type`, and separate connection factories for the reader and publisher. The binding validates the Gateway call against those trusted values. Use the existing [#452 public renderer](../stage2-public-slack/renderer.patch) and [#455 chart renderer](../stage2-category-charts/renderer-charts.patch).

```python
from nl_mart.local_publication import MartTarget
from nl_mart.stage2_filming_gold_binding import bind_stage2_filming_gold

open_gold = bind_stage2_filming_gold(
    enrollment,
    target=MartTarget(source_id=source_id, name="dm_daily_payment_by_product_type"),
    metric_id="dm_daily_payment_by_product_type.total",
    connect_read=connect_reader,
    connect_write=connect_publisher,
    category_column="product_type",
    metric_unit="원",
)
```

Within the approval transaction, take a transaction-scoped advisory lock keyed by the exact Gold schema and mart before checking registry and relation state. Recheck authorization under the lock. If the mart is unregistered, reject any preexisting relation at the exact mart name. Only after those checks may the publisher issue `CREATE TABLE IF NOT EXISTS`. For an existing registry row, verify its trusted source, table and column roles before using it. Insert the new version's rows, then insert the first registry row or update the two current fields. Recheck authorization again immediately before commit so creation, inserts and registry changes roll back together if approval fails.

## Read the current publication

Use the registry pointer in the same statement as the data read. This example uses the exact trusted mart identifier as the table and checks the registered source and roles. In application code, resolve and quote identifiers from the trusted binding.

```sql
SELECT mart.version, mart.day, mart.category, mart.total
FROM :"gold_schema".mart_registry AS registry
JOIN :"gold_schema".dm_daily_payment_by_product_type AS mart
    ON mart.version = registry.current_version
WHERE registry.mart_name = 'dm_daily_payment_by_product_type'
  AND registry.table_name = registry.mart_name
  AND registry.source_ref = 'game_demo.purchases'
  AND registry.time_column = 'day'
  AND registry.category_column = 'category'
  AND registry.metric_column = 'total'
  AND registry.metric_unit = '원'
ORDER BY mart.day, mart.category;
```
