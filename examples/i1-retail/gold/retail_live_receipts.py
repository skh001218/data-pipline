"""Verify the retained actual cut and issue immutable Airflow run inputs."""
import argparse
from contextlib import closing
from hashlib import file_digest, sha256
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory, NamedTemporaryFile

import retail_receipt as r
from retail_source_oracle import SourceState, verify_baseline


def checksum(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def checked(path, expected):
    raw = path.read_bytes()
    r.require(sha256(raw).hexdigest() == expected, f"evidence hash differs: {path.name}")
    return json.loads(raw)


def readonly_catalog(descriptor):
    from pyiceberg.catalog.sql import SqlCatalog

    path = Path(descriptor["uri"]).resolve(strict=True)
    warehouse = Path(descriptor["warehouse"]).resolve(strict=True)
    return SqlCatalog("elp_b2", uri=f"sqlite:///{path.as_uri()}?mode=ro&uri=true",
                      warehouse=warehouse.as_uri(), **{"init_catalog_tables": "false",
                      "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO"})


def put_once(directory, name, value):
    """Expose a synced complete file. A retry must reproduce its exact bytes."""
    payload = (r.encode(value) + "\n").encode()
    with NamedTemporaryFile(dir=directory, prefix=".pending-") as staged:
        staged.write(payload)
        staged.flush()
        os.fchmod(staged.fileno(), 0o444)
        os.fsync(staged.fileno())
        try:
            os.link(staged.name, directory / name)
        except FileExistsError:
            r.require(r.Files(directory)._bytes(name) == payload, f"immutable input differs: {name}")
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    return sha256(payload).hexdigest()


def actual_coordinates(doc, descriptor):
    source = doc["source_cut"]
    mark = source["incremental_snapshot_mark"]
    target = doc["live_identity"]["target"]
    entity, item = doc["entity"], doc["item"]
    r.require(doc["status"] == "verified" and doc["schema"] == "i1-03-retail-cut-v1"
              and doc["source_id"] == r.SOURCE and target["revision"] == r.REVISION
              and source["config_sha256"] == item["config_sha256"] == target["config_sha256"]
              and source["snapshot_lsn"] == item["snapshot_lsn"] == mark["snapshot_lsn"]
              and source["snapshot_sha256"] == item["snapshot_sha256"]
              and source["snapshot_uuid"] == item["baseline_uuid"]
              and source["snapshot_id"] == item["baseline_snapshot_id"]
              and entity["relations"] == {k: target["relations"][k] for k in r.ENTITY_TABLES}
              and target["database"] == mark["database"] and mark["status"] == "captured"
              and mark["format"] == target["cut_format"] == "pgoutput-export-v1"
              and source["readback"]["value_comparison"] == source["readback"]["d26"] == "pass"
              and source["readback"]["missing_keys"] == source["readback"]["duplicate_keys"] == 0
              and entity["duplicate_keys"] == entity["missing_changes"] == entity["content_mismatches"] == 0
              and entity["wal_status"] in {"reserved", "extended"}, "I1-03 cross-lane evidence differs")
    base = dict(id=source["snapshot_id"], parent=None, attempt_id=source["attempt_id"],
                lsn=source["snapshot_lsn"], snapshot_sha256=source["snapshot_sha256"],
                exported_snapshot_sha256=mark["exported_snapshot_sha256"], mvcc=mark["mvcc"],
                item_watermark=r.timestamp(mark["item_watermark"]).isoformat(),
                tables=source["readback"]["tables"])
    binding = dict(revision=r.REVISION, source_id=r.SOURCE, schema_version=2,
                   config_sha256=target["config_sha256"], system_id=target["system_id"],
                   database=target["database"], database_oid=target["database_oid"],
                   relations={f"retail.{k}": v for k, v in target["relations"].items()},
                   catalog_id="elp_b2:" + r.digest(descriptor),
                   entity_capture=dict(slot=target["slot"], publication=target["publication"],
                                       publication_oid=source["publication_oid"], plugin=target["plugin"],
                                       replica_identity="full", relations=sorted(r.ENTITY_TABLES)),
                   item_capture=dict(table="retail.order_items", watermark="ingest_at", overlap_seconds=900),
                   attempt_id=base["attempt_id"], snapshot_lsn=base["lsn"], baseline_id=base["id"],
                   baseline_sha256=r.digest(base),
                   iceberg=dict(baseline=dict(table=descriptor["snapshot_table"], uuid=source["snapshot_uuid"]),
                                entity=dict(table=descriptor["entity_changes_table"], uuid=entity["table_uuid"]),
                                item=dict(table=descriptor["item_delta_table"], uuid=item["table_uuid"])))
    return binding, base


def retained_evidence(doc, directory, base):
    evidence = {name: checked(directory / name, doc["evidence"][name]) for name in (
        "first-cut-receipt.json", "d22-through-5.json", "d22-retry.json", "entity-pre-d22.json",
        "entity-after-1.json", "entity-after-5.json", "entity-retry.json", "item-first.json",
        "item-reconcile.json", "item-retry.json")}
    first = evidence["first-cut-receipt.json"]
    r.require(first["phase"] == "ready" and first["cdc_batch"] is None
              and all(first[k] == v for k, v in doc["source_cut"].items()),
              "retained first cut differs")
    entity, item = doc["entity"], doc["item"]
    r.require(evidence["d22-through-5.json"] == evidence["d22-retry.json"]
              and evidence["entity-pre-d22.json"]["entity_cdc"]["rows"] == 0,
              "retained D-22 retry differs")
    reports = [evidence[name]["entity_cdc"] for name in ("entity-after-1.json", "entity-after-5.json")]
    for batch, report in zip(entity["batches"], reports, strict=True):
        r.require((batch["id"], batch["rows"], batch["end"], batch["end"], batch["sha256"]) ==
                  (report["bronze_snapshot_id"], report["rows"], report["checkpoint_lsn"],
                   report["acked_lsn"], report["bronze_sha256"]), "retained CDC batch differs")
    retry = evidence["entity-retry.json"]["entity_cdc"]
    r.require(retry["rows"] == 0 and retry["checkpoint_lsn"] == retry["acked_lsn"] == entity["ack_lsn"]
              and retry["bronze_snapshot_id"] == entity["batches"][-1]["id"]
              and retry["bronze_sha256"] == entity["batches"][-1]["sha256"], "retained ACK differs")
    reconcile = evidence["item-reconcile.json"]
    r.require(reconcile == item["reconcile"] and reconcile["status"] == "verified"
              and all(reconcile[k] == 0 for k in ("reconcile_missing", "unexpected_keys",
                                                  "duplicate_keys", "content_mismatches", "added"))
              and reconcile["compared_count"] == reconcile["source_count"] ==
              base["tables"]["order_items"]["rows"], "retained item reconciliation differs")
    previous = base["item_watermark"]
    for report in (evidence["item-first.json"], reconcile, evidence["item-retry.json"]):
        r.require(report["status"] == "verified" and report["snapshot_id"] == item["snapshot_id"] is None
                  and report["seen"] == report["added"] == report["redelivered"] == 0
                  and report["watermark_before"] == previous
                  and all(item[k] == v for k, v in report["baseline"].items())
                  and r.timestamp(previous) <= r.timestamp(report["watermark"]),
                  "retained empty item lane or watermark differs")
        previous = report["watermark"]
    r.require(previous == item["watermark"], "retained terminal item watermark differs")
    return evidence["d22-through-5.json"]


def legacy_entity_readbacks(state):
    proofs = {}
    for name in sorted(r.ENTITY_TABLES):
        checksum, count = sha256(), 0
        for _, payload in state.rows(name, "ordering"):
            identifier = json.loads(payload)[r.KEYS[name][0]]
            checksum.update((r.encode([identifier, payload]) + "\n").encode())
            count += 1
        proofs[name] = dict(rows=count, sha256=checksum.hexdigest(), missing=0, duplicate=0,
                            extra=0, content=0)
    return proofs


def compare_baseline(reader, binding, base, state):
    # Record physical keys seen in a disk index and compare each payload to XLSX state.
    state.conn.execute("CREATE TABLE seen (relation TEXT, key TEXT, PRIMARY KEY(relation,key)) WITHOUT ROWID")
    counts = dict.fromkeys(r.KEYS, 0)
    for table, key, payload in r.baseline_rows(reader, binding, base):
        r.require(state.get(table, key) == payload, f"pinned baseline and workbook differ for {table}")
        state.conn.execute("INSERT INTO seen VALUES (?,?)", (table, key))
        counts[table] += 1
    r.require(counts == {k: proof["rows"] for k, proof in base["tables"].items()},
              "pinned baseline coverage differs")
    return counts


def prepare_actual(*, handoff, handoff_sha, workbook, workbook_result, i102, i102_readback, output):
    doc = checked(handoff, handoff_sha)
    descriptor = doc["catalog"]
    binding, base = actual_coordinates(doc, descriptor)
    r.validate_binding(binding)
    audit = retained_evidence(doc, handoff.parent, base)
    iso = doc["iso_source"]
    book = iso["workbook_sha256"]
    retained = checked(workbook_result, iso["oracle_sha256"])
    independent = json.loads(i102.read_bytes())
    i102_got = json.loads(i102_readback.read_bytes())
    i102_source = i102_got["database_result"]
    r.require(iso["database_timezone"] == "UTC" and iso["date_style"] == "ISO, YMD"
              and i102_got["revision"] == r.REVISION and i102_got["workbook_sha256"] == book
              and i102_got["status"] == "pass" and all(i102_got["checks"].values())
              and i102_source["transaction_read_only"] == "on"
              and i102_source["transaction_isolation"] == "repeatable read"
              and i102_source["comparison"] == base_comparison(doc)
              and not any(i102_source["integrity"].values()), "independent I1-02 readback differs")
    catalog = readonly_catalog(descriptor)
    try:
        with TemporaryDirectory(dir=output, prefix="verify-") as scratch, closing(
                sqlite3.connect(Path(scratch) / "source.sqlite")) as conn:
            state = SourceState(conn)
            sheets = state.load_workbook(workbook, book)
            proof, comparison = verify_baseline(state, sheets, independent, book)
            r.require(proof == base["tables"] == retained["baseline_payloads"]
                      and base_comparison(doc) == independent["comparison"]
                      and comparison == retained["comparison"], "retained workbook proof differs")
            # The producer's baseline digest binds the four table proofs.
            r.require(r.digest(base["tables"]) == base["snapshot_sha256"],
                      "baseline readback hash differs")
            reader = r.Iceberg(catalog)
            counts = compare_baseline(reader, binding, base, state)
            expected, history = state.d22(audit, production=True)
            entity = {k: doc["entity"][k] for k in ("batches", "ack_lsn", "checkpoint_lsn")}
            item = dict(snapshot=None, watermark=doc["item"]["watermark"], rows=0, sha256=r.EMPTY)
            boundary = r.digest([r.digest(binding), base, entity, item])
            cut = dict(format=r.CUT_FORMAT, binding=binding, binding_id=r.digest(binding), baseline=base,
                       entity=entity, item=item, boundary=boundary, source_handoff_sha256=handoff_sha,
                       source_state=state.proof())
            r.validate_cut(cut, binding)
            observed, retained_transitions = [], []
            for row, table, before, after in r.entity_rows(reader, binding, cut):
                r.require(table == "customers" and row["data_origin"] == "simulated_change",
                          "retained actual cut contains entity changes outside its source evidence")
                committed = r.timestamp(row["committed_at"]).isoformat()
                observed.append((row["xid"], committed, row["key"], row["op"], before, after))
                retained_transitions.append(dict(step=len(observed), committed_at=committed,
                    before=before, after=after, **{k: row[k] for k in (
                    "source_table", "key", "op", "data_origin", "provenance", "change_lsn", "end_lsn", "xid")}))
            r.require(observed == expected and retained_transitions == doc["entity"]["transitions"],
                      "native entity changes differ from independently replayed source D-22")
            r.require(not list(r.item_rows(reader, binding, cut)), "nonempty item delta at retained cut")
            post = doc["source_readback_after_d22"]
            r.require(post["status"] == "pass" and post["d22_retry_no_additions"]
                      and post["mvcc"] and post["items"] == "item.reconcile"
                      and legacy_entity_readbacks(state) == post["entities"],
                      "same-cut retained post-D22 source readback differs")
            models = state.models(history)
    finally:
        catalog.engine.dispose()
    oracle_sha = put_once(output, "certified-oracle.json", dict(boundary=boundary, models=models))
    cut["oracle_sha256"] = oracle_sha
    cut["evidence"] = dict(workbook_sha256=book, workbook_result_sha256=iso["oracle_sha256"],
                           i102_sha256=checksum(i102), i102_readback_sha256=checksum(i102_readback),
                           d22_sha256=doc["evidence"]["d22-through-5.json"],
                           item_reconcile_sha256=doc["evidence"]["item-reconcile.json"],
                           post_d22_mvcc=post["mvcc"])
    cut_sha = put_once(output, "certified-cut.json", cut)
    put_once(output, "binding.json", binding)
    put_once(output, "catalog.json", descriptor)
    return dict(status="verified", boundary=boundary, certified_cut_sha256=cut_sha,
                oracle_sha256=oracle_sha, baseline_rows=counts, cdc_rows=len(observed), item_delta_rows=0,
                source_state=cut["source_state"], models={k: len(v) for k, v in models.items()})


def base_comparison(doc):
    return doc["source_cut"]["readback"]["i102_comparison"]


def bind_run(*, cut_path, cut_sha, oracle_path, output, dag_id, run_id, start, end):
    cut = checked(cut_path, cut_sha)
    binding = cut["binding"]
    r.require(cut["format"] == r.CUT_FORMAT and dag_id in {"batch_refresh", "batch_daily_close"}
              and isinstance(run_id, str) and bool(run_id), "invalid certified cut or run identity")
    r.validate_binding(binding)
    r.validate_cut(cut, binding)
    oracle = checked(oracle_path, cut["oracle_sha256"])
    r.require(oracle["boundary"] == cut["boundary"], "certified oracle boundary differs")
    start, end = r.timestamp(start), r.timestamp(end)
    generation = r.generation(dag_id, run_id)
    pin = {k: cut[k] for k in ("binding", "binding_id", "baseline", "entity", "item", "source_state",
                               "boundary", "source_handoff_sha256", "oracle_sha256")}
    pin.update(format=r.PIN_FORMAT, generation=generation, dag_id=dag_id, run_id=run_id,
               interval_start=start.isoformat(), interval_end=end.isoformat(), certified_cut_sha256=cut_sha)
    r.validate(pin, binding, dag_id, run_id, start, end)
    stem = generation.removeprefix("airflow:")
    r.require(sha256((r.encode(oracle) + "\n").encode()).hexdigest() == pin["oracle_sha256"],
              "certified oracle serialization differs")
    put_once(output, stem + ".oracle.json", oracle)
    put_once(output, stem + ".receipt.json", pin)
    return pin


def main():
    parser = argparse.ArgumentParser()
    modes = parser.add_subparsers(dest="operation", required=True)
    prepare = modes.add_parser("prepare-actual")
    for name in ("handoff", "workbook", "workbook-result", "i102", "i102-readback", "output"):
        prepare.add_argument("--" + name, type=Path, required=True)
    prepare.add_argument("--handoff-sha", required=True)
    bind = modes.add_parser("bind-run")
    for name in ("cut-path", "oracle-path", "output"):
        bind.add_argument("--" + name, type=Path, required=True)
    for name in ("cut-sha", "dag-id", "run-id", "start", "end"):
        bind.add_argument("--" + name, required=True)
    args = vars(parser.parse_args())
    command = args.pop("operation")
    args["output"] = args["output"].resolve()
    args["output"].mkdir(exist_ok=True)
    report = prepare_actual(**args) if command == "prepare-actual" else bind_run(**args)
    print(r.encode(report))


if __name__ == "__main__":
    main()
