"""Offline table lineage from an admitted mart registry row and installer artifacts."""

from collections.abc import Mapping
from hashlib import sha256

from generalization.cli import _load
from generalization.source_v2.validator import SCHEMA, _check


_MAX_BYTES = 1024 * 1024  # Installation artifact provider ceiling.
_MAX_EVENTS = 16_384
_MAX_DEPTH = 32
_MAX_TABLES = 128
_MAX_RELATIONSHIPS = 256
_B5_IDENTITY = ("rees46", "b2.app_events", "daily_event_totals", "aggregate")
_B5_REVISION = "v21.6/b5-backend-80afe22588e0-runtime-1"
_B5_MODEL_SHA256 = "1e57c114aaba878adee523ea73e0ed4d0d23043767f017a2cf59a3d625914a93"
_MISSING_STAGES = ("bronze_lineage_missing", "silver_lineage_missing")


def _label(value):
    return type(value) is str and 0 < len(value) <= 256 and value.isprintable() and bool(value.strip())


def _identifier(value):
    return _label(value) and not any(char.isspace() for char in value) and "->" not in value


def _artifact(raw, digest, name):
    if raw is None:
        return None, f"{name}_missing"
    if type(raw) is not bytes:
        return None, f"{name}_invalid"
    if len(raw) > _MAX_BYTES:
        return None, f"{name}_limit_exceeded"
    if sha256(raw).hexdigest() != digest:
        return None, f"{name}_digest_mismatch"

    try:
        import yaml
    except ImportError:
        return None, "config_parser_unavailable"
    try:
        # Preflight the YAML/JSON tree before construction. Aliases can share or
        # cycle structures that the schema checker would otherwise walk repeatedly.
        depth = 0
        for count, event in enumerate(yaml.parse(raw, Loader=yaml.SafeLoader), 1):
            if isinstance(event, yaml.CollectionStartEvent):
                depth += 1
            elif isinstance(event, yaml.CollectionEndEvent):
                depth -= 1
            if count > _MAX_EVENTS or depth > _MAX_DEPTH:
                return None, f"{name}_limit_exceeded"
            if isinstance(event, yaml.AliasEvent):
                return None, f"{name}_invalid"
        config = _load(raw)
    except (yaml.YAMLError, ValueError, OverflowError, RecursionError):
        return None, f"{name}_invalid"
    if type(config) is not dict:
        return None, f"{name}_invalid"
    return config, None


def _endpoint(value):
    table, sep, column = value.rpartition(".")
    if sep and _identifier(table) and all(table.split(".")) and _identifier(column):
        return table, column
    return None


def _source_relationships(config):
    entries = config.get("relationships", [])
    # The schema uses table.column. Check that field separately so an exact
    # declared schema.table key can serve as the table part of an endpoint.
    if type(entries) is not list or _check(config | {"relationships": []}, SCHEMA, ""):
        return None, "source_config_invalid"
    if config["connection"]["kind"] != "postgres":
        return None, "source_config_invalid" if entries else "source_tables_missing"
    if len(entries) > _MAX_RELATIONSHIPS:
        return None, "lineage_limit_exceeded"
    relationships = set()
    for entry in entries:
        if type(entry) is not str:
            return None, "source_relationship_invalid"
        left, sep, right = entry.partition("->")
        start, end = _endpoint(left.strip()), _endpoint(right.strip())
        if not sep or start is None or end is None:
            return None, "source_relationship_invalid"
        if start[0] not in config["tables"] or end[0] not in config["tables"]:
            return None, "source_relationship_table_undeclared"
        relationships.add((start, end))
    return relationships, None


def _mart_tables(definition, tables):
    measures = set(definition.get("measures", []))
    measures.update(definition[key] for key in ("measure", "numerator", "denominator")
                    if type(definition.get(key)) is str)
    dimensions = set(definition.get("by", []))
    selected = set()
    missing = set()
    referenced_measures = set()
    for value in measures | dimensions:
        endpoint = _endpoint(value)
        if endpoint is not None and endpoint[0] in tables:
            selected.add(endpoint[0])
            if value in measures:
                referenced_measures.add(value)
        elif "." in value or value in dimensions:
            missing.add("mart_input_reference_unresolved")
    if selected and (not measures or measures - referenced_measures):
        missing.add("measure_source_reference_missing")
    return selected, missing


def _connected(tables, relationships):
    neighbors = {table: set() for table in tables}
    for (left, _), (right, _) in relationships:
        neighbors[left].add(right)
        neighbors[right].add(left)
    pending = [tables[0]]
    seen = set(pending)
    while pending:
        adjacent = neighbors[pending.pop()] - seen
        seen.update(adjacent)
        pending.extend(adjacent)
    return len(seen) == len(tables)


def _result(status, *, reason=None, missing=(), nodes=(), edges=()):
    result = {"status": status, "nodes": list(nodes), "edges": list(edges), "missing": sorted(missing)}
    if reason is not None:
        result["reason"] = reason
    return result


def derive_mart_lineage(mart: Mapping, *, source_config=None, model_config=None):
    """Project evidence for a single trusted registry row, without I/O to its sources.

    Nodes use (kind, name) as identity. Reads are logical input links, and
    relationships preserve the configured direction and endpoint columns.
    A partial result carries evidence together with stable missing-data codes.
    """
    source_id, source_table, mart_id, operation = identity = tuple(
        mart.get(key) for key in ("source_id", "source_table", "mart_id", "operation")
    )
    if not all(_label(value) for value in identity) or not _identifier(source_table):
        return _result("unavailable", reason="mart_binding_invalid")
    config, error = _artifact(source_config, mart.get("source_config_sha256"), "source_config")
    if error:
        return _result("missing" if source_config is None else "unavailable", reason=error)
    if config.get("source_id") != source_id:
        return _result("unavailable", reason="config_source_mismatch")
    relationships, error = _source_relationships(config)
    if error:
        return _result("missing" if error == "source_tables_missing" else "unavailable", reason=error)
    if source_table not in config["tables"]:
        return _result("missing", reason="registered_source_table_undeclared")

    missing = set(_MISSING_STAGES)
    if identity == _B5_IDENTITY and mart.get("adapter_revision") == _B5_REVISION:
        model, error = _artifact(model_config, mart.get("model_config_sha256"), "model_config")
        if error:
            return _result("missing" if model_config is None else "unavailable", reason=error)
        if mart["model_config_sha256"] != _B5_MODEL_SHA256 or _check(model, SCHEMA, ""):
            return _result("unavailable", reason="b5_model_unrecognized")
        # The pinned B5 model declares the aggregate over its synthetic input.
        # The matching source declaration and registration identify its operational input.
        selected = {source_table}
    else:
        matches = [entry for entry in config.get("marts", []) if entry["name"] == mart_id]
        if not matches:
            return _result("missing", reason="mart_definition_missing")
        if len(matches) != 1 or matches[0]["op"] != operation:
            return _result("unavailable", reason="definition_binding_mismatch")
        selected, unresolved = _mart_tables(matches[0], config["tables"])
        missing.update(unresolved)
        if not selected:
            return _result("missing", reason="mart_input_references_missing", missing=missing)
    if len(selected) > _MAX_TABLES:
        return _result("unavailable", reason="lineage_limit_exceeded")

    included = [(start, end) for start, end in sorted(relationships)
                if start[0] in selected and end[0] in selected]
    tables = sorted(selected)
    if not _connected(tables, included):
        missing.add("source_relationships_missing")
    nodes = [{"kind": "mart", "name": mart_id}]
    nodes.extend({"kind": "source_table", "name": table} for table in tables)
    edges = [{"kind": "mart_input", "from": table, "to": mart_id} for table in tables]
    edges.extend({"kind": "source_relationship", "from": start[0], "to": end[0],
                  "from_column": start[1], "to_column": end[1]} for start, end in included)
    return _result("partial", nodes=nodes, edges=edges, missing=missing)
