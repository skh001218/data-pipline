"""Pure offline §18.5 / N-02 decision candidate, independent of any validator.

The trusted caller supplies requirements and observations for the SAME fixture.
Each columns list must enumerate all configured column references. Compatibility
is an observation for that column's complete configured uses and table role;
no SQL type-to-role mapping is defined or inferred here. duplicate_keys describes
exactly the declared key tuple (including composite keys), not each component.
The caller must obtain effective write capability separately: a read-only account
name, secret reference, or connection declaration is never privilege evidence.

True/False are explicit observations; None, missing, and non-bool values are
unknown. This function performs no I/O, schema discovery, scans, or execution.
"""
from collections.abc import Mapping


def _mapping(value):
    # Missing nested evidence must yield a rejection rather than an exception.
    return value if isinstance(value, Mapping) else {}


def _names(value):
    return (isinstance(value, (tuple, list)) and bool(value)
            and all(isinstance(name, str) and bool(name) for name in value))


def decide(requirements, evidence, effective_write_capability):
    """Return {allowed: bool, issues: [{path, code}]} without mutating inputs.

    requirements: {table: {role, columns: [name, ...], key: [name, ...]}}
    evidence: {table: {exists: bool|None,
        columns: {name: {exists: bool|None, role_type_compatible: bool|None}},
        duplicate_keys: bool|None}}
    effective_write_capability: bool|None (True means writes are possible).
    Approval is limited to these supplied observations, not a DB safety claim.
    """
    issues = []

    def reject(path, code):
        issues.append({"path": path, "code": code})

    # Identity comparisons deliberately exclude strings, integers, and truthiness.
    if effective_write_capability is True:
        reject("connection.effective_write_capability", "writes_observed")
    elif effective_write_capability is not False:
        reject("connection.effective_write_capability", "write_capability_unknown")

    requirements = _mapping(requirements)
    evidence = _mapping(evidence)
    if not requirements:
        reject("tables", "requirements_missing")

    for table, raw_spec in requirements.items():
        path = f"tables.{table}"
        spec = _mapping(raw_spec)
        columns, key = spec.get("columns"), spec.get("key")
        # These are minimal decision inputs, not full source-contract validation.
        if (not isinstance(table, str) or not table
                or spec.get("role") not in ("event_stream", "entity_state", "dimension")
                or not _names(columns) or not _names(key)
                or any(name not in columns for name in key)):
            reject(path, "requirements_incomplete")
            continue

        observed = _mapping(evidence.get(table))
        exists = observed.get("exists")
        if exists is False:
            reject(path, "table_absent")
        elif exists is not True:
            reject(path, "table_unknown")

        for column in columns:
            column_path = f"{path}.columns.{column}"
            metadata = _mapping(_mapping(observed.get("columns")).get(column))
            column_exists = metadata.get("exists")
            if column_exists is False:
                reject(column_path, "column_absent")
            elif column_exists is not True:
                reject(column_path, "column_unknown")
            compatible = metadata.get("role_type_compatible")
            if compatible is False:
                reject(column_path, "type_incompatible")
            elif compatible is not True:
                reject(column_path, "type_compatibility_unknown")

        duplicates = observed.get("duplicate_keys")
        if duplicates is True:
            reject(f"{path}.key", "duplicate_keys")
        elif duplicates is not False:
            reject(f"{path}.key", "duplicate_keys_unknown")

    return {"allowed": not issues, "issues": issues}
