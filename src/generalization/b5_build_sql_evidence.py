"""Read B5 publication evidence without importing the batch runtime."""

from hashlib import sha256
import json


def _digest(value):
    canonical = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return sha256(canonical.encode("utf-8")).hexdigest()


def read_published_build_sql(connection, binding_id, *, identity, config_digest, published_version=None):
    """Read exact incremental query bytes for the current ctl/Gold head.

    The caller supplies an admitted connection with the existing registry,
    head and stage receipt read grants. An optional version pins a prior head
    read. Return None for an unavailable head or a legacy publication.
    """
    source, table, mart, revision = identity
    row = connection.execute("""
        SELECT r.generation, r.candidate_ref, r.silver_run, r.affected_days,
               g.body, r.quality_ref, r.publish_ref, p.body, s.model_config_sha256
        FROM ctl.mart_registry m
        JOIN ctl.source_registry s USING (binding_id)
        JOIN ctl.refresh_run r ON (r.binding_id, r.generation, r.candidate_ref) =
                                   (m.binding_id, m.published_generation, m.published_version)
        JOIN b5_fixture.refresh_head h ON h.singleton = 1 AND h.version = r.candidate_ref
        JOIN b5_fixture.refresh_stage g ON g.ref = r.candidate_ref AND g.stage = 'refresh_gold'
        JOIN b5_fixture.refresh_stage p ON p.ref = r.publish_ref AND p.stage = 'publish'
        WHERE m.binding_id = %s AND m.mart_id = %s AND m.operation = 'aggregate'
          AND m.adapter_revision = %s AND (s.source_id, s.source_table) = (%s, %s)
          AND r.quality_passed IS TRUE AND r.published_at IS NOT NULL
    """, (binding_id, mart, revision, source, table)).fetchone()
    if row is None or (published_version is not None and published_version != row[1]):
        return None
    generation, version, run_id, days, gold_body, quality_ref, publish_ref, publish_body, config_sha256 = row
    gold, publish = json.loads(gold_body), json.loads(publish_body)
    evidence = gold["payload"].get("build_sql")
    if evidence is None and "build_sql_sha256" not in publish["payload"]:
        return None
    if (_digest(gold) != version or _digest(publish) != publish_ref
            or gold["stage"] != "refresh_gold" or publish["stage"] != "publish"
            or _digest(gold["context"]) != generation or gold["context"] != publish["context"]
            or gold["context"]["dag_id"] != "batch_refresh" or publish["parent"] != quality_ref
            or publish["payload"]["version"] != version or quality_ref is None
            or config_sha256 != config_digest or gold["payload"].get("dbt_verified") is not True
            or not isinstance(evidence, dict) or evidence.get("format") != "b5/dbt-build-sql/1"
            or _digest(evidence) != publish["payload"].get("build_sql_sha256")
            or evidence["silver_run"] != run_id or gold["payload"]["silver_run"] != run_id
            or evidence["affected_days"] != days or gold["payload"]["days"] != days
            or not set(days) <= set(evidence["dbt_days"])):
        raise ValueError("B5 build SQL publication binding mismatch")
    query = evidence["sql"].encode("utf-8")
    if (not query.strip() or sha256(query).hexdigest() != evidence["sql_sha256"]
            or evidence["sql_sha256"] != evidence["recompiled_sql_sha256"]
            or evidence["dbt_invocation_id"] == evidence["dbt_compile_invocation_id"]):
        raise ValueError("B5 build SQL digest mismatch")
    return {"published_generation": generation, "published_version": version,
            "publish_ref": publish_ref, "config_sha256": config_sha256, "adapter_revision": revision,
            "refresh_mode": "incremental", "full_sql": None, "incremental_sql": query,
            **{field: evidence[field] for field in (
                "sql_sha256", "recompiled_sql_sha256", "silver_run", "dbt_days", "affected_days",
                "dbt_project_sha256", "dbt_version", "dbt_invocation_id", "dbt_compile_invocation_id",
            )}}
