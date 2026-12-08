# I1-08 DB Explorer handoff

I1-04 is accepted. Its scheduled Retail publication in `elp_mart` supplies the Gold contract for I1-08. The Explorer override and opt-in Retail catalog passed an isolated authenticated Chromium comparison. Final installation in the shared Retail project is not covered by that test.

## Compose and installer contract

Merge [the I1-08 override](../db_explorer/compose.i1-retail.override.yaml) after the Explorer base and the I1 storage and realtime layers in one Compose project. The upstream layers must define `elp-ops-db`, `elp-mart-db` and `clickhouse`. Use Compose with support for `!reset` and `!override` (verified with v5.8.0). The final Compose owner must preserve each layer's source paths when assembling files from different directories. A single `-f` merge resolves relative paths against its first file or explicit project directory. In particular, Explorer needs the repository root as its build context and `db_explorer/Dockerfile` as its Dockerfile.

- `db-explorer` keeps `network_mode: none`. The app owns `/ingress/explorer.sock` and reads `/egress/routes/db-<id>.sock` on the read-only egress volume. The ingress service reads the ingress volume and serves HTTPS through its frontend listener on container port 8443. The override clears the host publish. The final installer needs an approved internal browser path to that listener.
- Only egress and the three I1 upstreams join the Explorer `databases` network, which is internal. Egress leaves the base `upstreams` network. The databases retain their `default` network path for existing consumers. The override clears all three database port publishes and removes the Explorer ClickHouse fixture and its volume from the rendered model.
- Choose a nonoverlapping `DB_EXPLORER_DATABASE_SUBNET` (base default `10.83.249.0/24`) and reserve three distinct IPv4 addresses in it. Set the variables below and copy the same addresses into the installer pin map. The egress relay uses the numeric pin and the exact registered port. Keep the installation JSON and pins under installer control, and recreate the affected services when changing bind-mounted configuration or the network allocation.

| Example install ID | JSON `engine` / `tab` | JSON `host` / `port` / `database` | Compose IPv4 variable |
| --- | --- | --- | --- |
| `ops_i108` | `postgresql` / `operational` | `elp-ops-db` / `5432` / `elp_ops` | `I1_DBX_OPS_IP` |
| `retail_i108` | `postgresql` / `mart` | `elp-mart-db` / `5432` / `elp_mart` | `I1_DBX_MART_IP` |
| `windows_i108` | `clickhouse` / `mart` | `clickhouse` / `8123` / `rt` | `I1_DBX_CLICKHOUSE_IP` |

Supply these rows in `connections` with an installer-chosen `id`, UI `name`, and explicit `tls` policy on each row. Use `disable` for an approved private plaintext listener and `verify-full` for a TLS listener with a trusted certificate for the registered name. The base Compose binds `DB_EXPLORER_CONFIG_FILE` read-only into the app and egress and `DB_EXPLORER_PINS_FILE` read-only into egress. The pin file must contain exactly `db-<id>` for each registered DB when `mail` is `{}`. IDs can change without a Compose edit. Match any ID references in `masks` and `query_connections` as well.

Use dedicated Explorer logins. Operational PostgreSQL needs only the reviewed `retail.orders`, `retail.order_items`, `retail.customers`, and `retail.products` read scope, with installer-approved masking. The Retail mart login needs `CONNECT`, schema `USAGE`, and `SELECT` on the three serving views and the head and publication tables described below. Verify effective privileges, including inherited and `PUBLIC` grants. Explorer's PostgreSQL admission rejects ownership, elevated roles, and effective write, database `TEMP`, and schema `CREATE` privileges. The ClickHouse login needs a bounded read-only profile and scoped grants for `rt` serving reads that pass the existing settings and grant checks. Keep credentials out of the registration and pin files. Leave `query_connections` empty for this handoff. The existing PostgreSQL SQL pane binds enabled targets to B5.

For render-only checks use `mail: {}` and an empty `DB_EXPLORER_MAIL_SECRET_DIR`. The current runtime returns an unconfigured auth API with empty mail, so a later authenticated browser check needs a fixture-only TLS SMTP sink with its own approved internal topology and `mail` pin. It needs no external provider.

## Retail catalog adapter prerequisite

The accepted I1-04 scheduled run `scheduled__2026-12-07T06:30:00+00:00` published version 1. Its Dev-owned `retail-i104-scheduled-live/runtime/schema.sql`, `runtime/retail_gold_backend.py`, and `independent-readback.json` define the schema, transaction and baseline below. The counts are prior direct readback evidence.

| Retail serving view | Row key | Version 1 rows |
| --- | --- | ---: |
| `gold_online_retail_ii.daily_sales` | `business_date` (London day) | 604 |
| `gold_online_retail_ii.order_tier` | `order_id` | 45,336 |
| `gold_online_retail_ii.orders_by_tier` | `tier` | 1 |

Retail stores model rows in `gold_online_retail_ii.rows` and exposes them through those three views. The publisher replaces the rows and atomically advances `retail_gold_ctl.head(singleton, version, receipt)` alongside `retail_gold_ctl.publication(version, generation, receipt)`. The receipt carries `version`, `generation`, `publication_ref`, `quality`, `input`, and the Gold fingerprint. Head version 0 is unpublished.

The base B5 catalog discovers marts by joining `ctl.source_registry`, `ctl.mart_registry`, `ctl.refresh_run` and, for history, `ctl.capture_run`. Retail publishes its own metadata in `retail_gold_ctl`. The B5 serving adapter recognizes only `rees46 / b2.app_events / daily_event_totals / aggregate`, revision `v21.6/b5-backend-80afe22588e0-runtime-1` and the pinned B5 model digest in [`mart_catalog.py`](../src/db_explorer/mart_catalog.py). Its serving contract requires the heap table `b5_fixture.gold(event_day date, event_count bigint, amount_minor_sum bigint)` and an exact version match in `b5_fixture.refresh_head`. B5-shaped registry rows alone cannot enable Retail counts or previews.

An independently developed Retail adapter is present as work in progress in this worktree. Its installer option is `retail_mart_connections`, a list of selected mart connection IDs, for example `["retail_i108"]`. The installer needs an approved build containing that adapter and its dispatch before enabling the option. The current candidate wires list, overview and simple preview. Verify the following contract when accepting it.

1. Bind an installer-approved mart connection and source identity `online_retail_ii` to the three reviewed views. Dispatch the batch catalog operations for that target in [`catalog_read.py`](../src/db_explorer/catalog_read.py). Use stable model IDs and allowlisted schema, view, column and key definitions. Keep Retail on its own publication contract and preserve existing B5 dispatch.
2. In one bounded `REPEATABLE READ READ ONLY` transaction per read, load the singleton Retail head and its publication row, require a positive version, matching head and registry receipts and matching version and generation, a publication reference and successful quality evidence. Verify the serving view shapes, and read counts or rows in that same snapshot. Stop with an explicit unavailable result for missing or inconsistent publication evidence or view shape. Represent head version 0 as unpublished.
3. Return `batch.list` and the existing `batch.overview` response with exact `count(*)` per view in `row_count.value`. Keep simple preview on the same views, enforce configured masks in projection, search and sorting, and use the model key for stable paging. Preserve exact money values and the `simulated_change` provenance in the tier views. Structure, full preview, lineage, refresh history and build SQL need separate supported Retail operations if enabled.
4. Compare the authenticated UI mart list and counts against an independent reader at the same publication version. Query `count(*)` on each serving view and record the version and receipt reference with the results. The version 1 counts above sum to 45,941. Use fresh direct counts for later versions.

## Verification and remaining gaps

This handoff rendered default and all-profile Compose models against both repository storage/realtime bases and the Dev I1 storage/realtime bases, with dummy files and locally assigned pins. All four renders passed topology assertions. They checked the app namespace setting and hardening, the two socket-volume directions, read-only installer binds, the exact members of the internal DB network, the three pinned service IPs, the retained default network, zero host port publishes, and removal of the DBX fixture and fixture volume. The same test validated all three targets with `TargetRegistry` and the actual relay policy compiler and rejected missing and extra pins. It used `docker compose config --no-path-resolution --format json` to test the model without relying on cross-layer path rebasing.

The host-only F29 verifier passed via `PYTHONDONTWRITEBYTECODE=1 python -m db_explorer.network.verify_policy`. It opened Unix sockets and loopback dummy TCP sinks for registered routes, including a synthetic mail route, and verified unknown routes and reachable traps were denied. The existing Explorer tests for network policy, target registration, leases, query runtime and transport, HTTPS bootstrap, database relay and B5/realtime catalog behavior reported **159 passed, 14 deselected**. The deselected tests require disposable DB containers. A separate artifact check matched the accepted Retail readback to the three view definitions and confirmed that the B5 serving adapter rejects a Retail identity before issuing SQL.

`python -B db_explorer/verify_i108_browser.py --retail-schema <accepted-I1-04-schema.sql>` exercises the logged-in application and both database relays with disposable data and a fixture-only SMTP sink. It compares the three Retail and four ClickHouse names and exact counts with direct SQL before and after Chromium. Realtime counts use their fixed serving views (not the underlying revision table); a count timeout is reported independently from the latest window metadata.

The final installer still needs real pins, internal HTTPS, and dedicated read-only roles and masks. Direct inspection in `elp_mart` found the existing `retail_i104_reader` has effective `TEMP` as well as `SELECT` on the head and publication; it does not qualify for Explorer admission. Do not relax admission or change this shared role to make the candidate work. Rerun authenticated comparison against the installed Retail and realtime data after the approved read-only endpoints are available.
