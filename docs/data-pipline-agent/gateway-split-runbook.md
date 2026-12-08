# Data-Pipline Gateway split runbook

The shared Hermes Gateway serves the approved sibling roster. A dedicated named Gateway serves only `data-pipline` and owns its Slack receiver. A distinct cutover approval governs any runtime change. The source PR can merge independently.

## Review the source

- Review [standalone.patch](../../examples/i1-retail/slack-overlay/data-pipline-split/standalone.patch) against the reviewed Hermes source containing the existing ELP standing-policy composition and exact credential source. The patch paths are relative to the Hermes source root. Check applicability with `git apply --check <path-to-standalone.patch>` from an isolated review copy of that source.
- The patch scopes startup to the approved named profile, composes standing policy after writer and session authority are available, and uses the bundled Slack adapter for that profile. Startup and reconnect obtain the exact credentials per attempt. Missing policy or ownership keeps the receiver closed. Explicit disablement prevents connection, and a temporarily unavailable credential source enters the retry path. Protected Slack turns still require native provenance and profile-scoped authorization.
- From the product repository root, run the standard-library fixtures with `python3 -IB tests/test_data_pipline_split_checks.py`. [The check module](../../examples/i1-retail/slack-overlay/data-pipline-split/split_checks.py) evaluates observations supplied by a trusted caller. Manager operations, attestation and grant issuance belong to the separately reviewed runtime integration.
- For a source-only rollback, the lead can revert the source change through the normal PR process. Runtime ownership, once changed separately, requires the recovery procedure below.

## Before an authorized cutover

1. Confirm the approved shared roster includes Data-Pipline, and record the approved launch and configuration rollback inputs in the operator's controlled system. Confirm the current shared invocation owns the expected writers and the sole target Slack receiver. Check that the protected inputs for siblings match the approved baseline.
2. Require a trusted action grant and a fresh, invocation-bound report from every expected owner. The grant must cover the current rollout phase and enforce exclusion against competing actions. Verify admission at transport ingress before acknowledgement or through durable upstream retention. Verify queue and producer quiescence for client and native work, cron and external triggers, startup and reconnect, completion and delivery. Run the independent deployment actor without a Hermes completion notification or watcher. Leave existing Gateway lifecycle notifications unchanged unless the rollout scope expressly says otherwise.
3. Require exact zero-work reports across all covered queues. Partial, stale, unavailable or ambiguous reports hold the action. Existing work drains under the fence. Preserve pending obligations and keep existing session history in its current namespace. The named standalone Gateway uses the Hermes standalone session namespace.

## Observe ownership during transfer

1. Follow the approved manager procedure to retire the original shared owner. Verify it has exited, its cgroup is empty, and its endpoints, writer reservations and receiver reservation have cleared. Require independent manager confirmation for an empty phase.
2. Verify the replacement shared owner serves the exact sibling roster with one writer per profile and no target receiver. Confirm the target writer and receiver are vacant before the dedicated launch.
3. Verify the dedicated owner serves only Data-Pipline and that every observed writer belongs to the correct current owner. Verify exactly one target Slack receiver on the dedicated Gateway using connection-bound authentication, TLS receive liveness and native dispatch readiness. Process readiness alone is insufficient.
4. Use the approved observation window and sampling limits to verify stable ownership, connection and sibling behavior. Stop at any ownership conflict, gap in required observations, or change of the accepted connection or invocation. A dedicated restart, if separately approved, requires a distinct observation of the old dedicated owner clearing, the new owner binding, and the shared owner and its work continuing through the restart.

## Restore shared ownership

1. Obtain a fresh rollback grant and requalify the current phase. Reconcile any ambiguous stop or start with the manager and the approved recovery procedure before proceeding. An expired forward grant or a missing endpoint cannot establish vacancy. If forward transfer stopped before readiness, use the approved recovery procedure for the manager-confirmed ownership phase.
2. Verify the dedicated owner has fully retired and released its writer and receiver before restoring target ownership to shared. For a full-stop recovery, also retire any shared replacement and positively prove the empty phase before restoring the approved launch and configuration inputs. Hold on unexpected ownership, configuration drift or an unconfirmed manager result.
3. Verify the restored shared Gateway serves the entire approved roster, has one writer per profile, and owns the sole Data-Pipline Slack receiver with verified native dispatch. Verify dedicated resources are clear and sibling launch inputs match the approved baseline. Require the same stable observation window before declaring recovery complete.
4. Give the independent observer the terminal outcome only after the executor's action and exit match the approved phase. Missing or inconsistent confirmation holds the outcome.
