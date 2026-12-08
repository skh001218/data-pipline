# Stage 2 combined Gateway startup smoke

`gateway-authority.template.json` is an inert draft pinned to merged #426 at `53b61a7c3ea7941188a48e3d3ee362ce2030d8cd`. Both approval flags are `false`, the expiry is past, and the binding values are placeholders. Keep the example out of `ELP_STAGE2_AUTHORITY`.

This is an opt-in historical reproduction, not a general regression or a release gate. An ordinary checkout does not include Dev's sealed overlay or the supplied source SQL. Do not bypass either input or read from production to run the test. The default test run skips this harness.

## Operating authority and preflight

The authorized Dev release owner supplies the separate `stage2-snapshot-gold-preflight/gateway-authority.json` after verifying the exact registered v1 first-load receipt, approving the HTTPS Explorer reference, and obtaining independent verification of the Gold endpoint and service binding from the Gold service owner. The operating authority carries explicit approval to supersede the revoked Phase 2 and a future ISO 8601 expiry with a timezone.

| Binding | Evidence the owner supplies |
| --- | --- |
| Source and receipt | Exact `source_id`, `source_version`, `object_id`, `config_sha256`, `job_id`, and `silver_sha256` from the registered `game_demo.purchases` snapshot keyed by `purchase_id`. |
| `registry` | The sealed Slack registry for the approved Data-Pipline receiver and its exact installation, channel, and `query_create` actor. |
| `snapshot` | A trusted Python binding exporting read-only `JOBS` for the registered store, load root, and receipt reader, plus the separately authorized #426-compatible `MODEL`. |
| `gold` | A trusted Python binding exporting `open_gold(enrollment, *, target, metric_id)` for `gold_<source_id>.dm_daily_payment` and `dm_daily_payment.total`. The service provides `publish_and_register`, `read_committed`, `read_registered`, and `read_rows`, with dedicated permissions and credentials. |

Use three distinct absolute canonical binding paths and the SHA-256 of each file's exact bytes. The Gateway checks that the authority and binding files are regular, single-link files owned by the Gateway process UID and have no group or other write bits. The Python bindings are executed during startup. Snapshot import must avoid collection and service mutation, and Gold import must avoid provisioning and network calls.

The Dev readback printed `HOLD: Stage2 authority or receipt unavailable`. The immediate cause in the inspected artifact was the missing `stage2-snapshot-gold-preflight/gateway-authority.json`. The authority reader's `Path.resolve(strict=True)` raises `FileNotFoundError` at that path, and `check-authority.py` masks exceptions from `build()` with that one HOLD message. The companion handoff records completed source collection. Admission still depends on the owner-issued authority and its approved bindings. The preflight opens the local registration and checks the receipt and attested Silver. It leaves the Gold endpoint check to the service owner.

## Verify the sealed Dev candidate

Set `COMBINED_RELEASE` to the absolute path of a separate copy of the sealed Dev `combined-release` directory. Keep its sibling Phase 1 `runtime-manifest.jsonl` in the original relative layout for verification. Use Dev's sealed copy without modifying production. `smoke.sh` uses a network-disabled sandbox; do not substitute `rollout.py apply` or run the production preflight's binding modules.

```bash
(
  cd -- "$COMBINED_RELEASE" &&
  /usr/bin/python3 -IB verify.py &&
  ./smoke.sh
)
```

## Run the offline pytest harness

Run from the checkout containing the smoke test. Set `STAGE2_PRODUCT_ROOT` to the absolute path of a checkout at the pinned #426 commit and `GAME_SOURCE_SQL` to the absolute path of the supplied `game_source_tables-postgres.sql` handoff. The test uses the sealed `runtime/repo` directory for Gateway code and the pinned checkout's `src` for product imports. The Python environment needs the repo test dependencies, PyIceberg SQL catalog dependencies, and Slack SDK with `TableBlock` support. The PostgreSQL fixture uses the local Docker socket and a cached `postgres:18.7` image. Run in an offline environment and apply the SQL only in the harness's disposable PostgreSQL instance.

```bash
STAGE2_GATEWAY_OVERLAY_ROOT="$COMBINED_RELEASE/runtime/repo" \
STAGE2_GAME_SOURCE_SQL="$GAME_SOURCE_SQL" \
PYTHONPATH="$STAGE2_PRODUCT_ROOT/src" \
  .venv/bin/python -B -m pytest -o pythonpath= -q -p no:cacheprovider tests/test_stage2_combined_startup_smoke.py
```

The isolated harness uses fixture approval, a scripted model response, and local test services. A passing run provides fixture evidence for startup. Before any actual model call, the authorized Dev owner must explicitly approve the real #426-compatible `MODEL` adapter for this Stage 2 route and its authorized execution context. That approval is separate from fixture approval and from the earlier Phase 1 model route.
