"""Compile F-46 wizard selections against a caller-bound PostgreSQL inspection.

The caller owns probe/version freshness, caller and connection binding, and
dispatch. The browser's inspection response alone lacks the evidence needed
for key, time, and CDC selections. Compilation performs configuration checks
only. Relationship declarations carry no foreign-key or join-safety proof.
"""


def validate(contract):
    # Keep the legacy validator optional in the Explorer-only image.
    from generalization.source_v2.validator import validate as validate_v2

    return validate_v2(contract)


class SourceConfigError(ValueError):
    """A safe error containing a stable code and a field path."""

    def __init__(self, code: str, path: str) -> None:
        self.code = code
        self.path = path
        super().__init__(f"{code} at {path}")


def _text(value, path, *, allow_empty=False):
    if (
        not isinstance(value, str)
        or "\x00" in value
        or any("\ud800" <= char <= "\udfff" for char in value)
        or (not allow_empty and not value.strip())
    ):
        raise SourceConfigError("invalid_text", path)
    return value


def _fields(value, required, path):
    if not isinstance(value, dict) or value.keys() != required:
        raise SourceConfigError("invalid_fields", path)


def _sequence(value, path):
    if not isinstance(value, (list, tuple)):
        raise SourceConfigError("invalid_list", path)
    return value


def _column(columns, value, path):
    name = _text(value, path)
    if name not in columns:
        raise SourceConfigError("invalid_columns", path)
    return name


def _inspected_objects(inspect):
    if not isinstance(inspect, dict):
        raise SourceConfigError("invalid_inspection", "inspect")
    objects = {}
    names = set()
    for index, item in enumerate(_sequence(inspect.get("objects"), "inspect.objects")):
        path = f"inspect.objects[{index}]"
        if not isinstance(item, dict) or item.get("kind", "table") != "table":
            raise SourceConfigError("invalid_inspection", path)
        object_id = _text(item.get("id"), f"{path}.id")
        schema = _text(item.get("schema"), f"{path}.schema")
        name = _text(item.get("name"), f"{path}.name")
        if object_id in objects or (schema, name) in names:
            raise SourceConfigError("duplicate_object", path)
        names.add((schema, name))
        objects[object_id] = item
    return objects


def _inspected_columns(item, path):
    columns = {}
    for index, value in enumerate(_sequence(item.get("columns"), f"{path}.columns")):
        column_path = f"{path}.columns[{index}]"
        if not isinstance(value, dict):
            raise SourceConfigError("invalid_inspection", column_path)
        name = _text(value.get("name"), f"{column_path}.name")
        data_type = _text(value.get("type"), f"{column_path}.type")
        nullable = value.get("nullable")
        if name in columns or (nullable is not None and type(nullable) is not bool):
            raise SourceConfigError("invalid_inspection", column_path)
        columns[name] = {"name": name, "type": data_type, "nullable": nullable}
    if not columns:
        raise SourceConfigError("invalid_inspection", f"{path}.columns")
    return columns


def _table(selection, inspected, path):
    mode = selection["mode"]
    if mode not in ("snapshot", "incremental", "cdc"):
        raise SourceConfigError("invalid_mode", f"{path}.mode")
    if mode == "cdc" and inspected.get("cdc") is not True:
        raise SourceConfigError("cdc_unavailable", f"{path}.mode")

    columns = _inspected_columns(inspected, path)
    key = selection["keyColumn"]
    key_path = f"{path}.keyColumn"
    if key is not None:
        key = _column(columns, key, key_path)
        primary = _sequence(inspected.get("primaryKey", ()), key_path)
        unique = _sequence(inspected.get("uniqueKeys", ()), key_path)
        if columns[key]["nullable"] is not False or not any(
            candidate in ([key], (key,)) for candidate in (primary, *unique)
        ):
            raise SourceConfigError("invalid_columns", key_path)
    elif mode != "snapshot":
        raise SourceConfigError("invalid_columns", key_path)

    time = selection["timeColumn"]
    time_path = f"{path}.timeColumn"
    if time is not None:
        time = _column(columns, time, time_path)
        temporal = _sequence(inspected.get("timeColumns", ()), time_path)
        if time not in temporal or (mode == "incremental" and columns[time]["nullable"] is not False):
            raise SourceConfigError("invalid_columns", time_path)
    elif mode == "incremental":
        raise SourceConfigError("invalid_columns", time_path)

    return {
        "objectId": selection["objectId"],
        "schema": inspected["schema"],
        "name": inspected["name"],
        "mode": mode,
        "keyColumn": key,
        "timeColumn": time,
        "columns": list(columns.values()),
    }, columns


def _target(tables, object_id, column, path, *, table_allowed=False):
    object_id = _text(object_id, f"{path}.objectId")
    if object_id not in tables:
        raise SourceConfigError("unknown_object", f"{path}.objectId")
    if column is not None or not table_allowed:
        column = _column(tables[object_id], column, f"{path}.column")
    return {"objectId": object_id, "column": column}


def _relations(rows, tables):
    output = []
    for index, row in enumerate(_sequence(rows, "relations")):
        path = f"relations[{index}]"
        _fields(row, {"fromObjectId", "fromColumn", "toObjectId", "toColumn", "definition"}, path)
        left = _target(tables, row["fromObjectId"], row["fromColumn"], f"{path}.from")
        right = _target(tables, row["toObjectId"], row["toColumn"], f"{path}.to")
        if left == right:
            raise SourceConfigError("same_relation_endpoint", path)
        output.append({
            "from": left,
            "to": right,
            "definition": _text(row["definition"], f"{path}.definition", allow_empty=True),
        })
    return output


def _terms(rows, tables):
    output = []
    for index, row in enumerate(_sequence(rows, "terms")):
        path = f"terms[{index}]"
        _fields(row, {"objectId", "column", "term", "definition"}, path)
        target = _target(tables, row["objectId"], row["column"], path, table_allowed=True)
        output.append({
            **target,
            "term": _text(row["term"], f"{path}.term"),
            "definition": _text(row["definition"], f"{path}.definition"),
        })
    return output


def _compile_source_v2(config, options):
    path = "source_v2"
    _fields(options, {"schema", "connection", "tables"}, path)
    schema = _text(options["schema"], f"{path}.schema")
    connection = options["connection"]
    if not isinstance(connection, dict) or connection.get("kind") != "postgres":
        raise SourceConfigError("invalid_source_v2", f"{path}.connection")
    if config["terms"]:
        raise SourceConfigError("unsupported_source_v2", "terms")

    tables = config["tables"]
    supplied = options["tables"]
    _fields(supplied, {table["objectId"] for table in tables}, f"{path}.tables")
    specs = {}
    table_names = {}
    for index, table in enumerate(tables):
        table_path = f"tables[{index}]"
        if table["schema"] != schema or table["mode"] == "snapshot":
            raise SourceConfigError("unsupported_source_v2", table_path)
        object_id = table["objectId"]
        mode = table["mode"]
        fields = {"role", "overlap_minutes"} if mode == "incremental" else {"role"}
        _fields(supplied[object_id], fields, f"{path}.{table_path}")
        spec = {"key": table["keyColumn"], "capture": mode, **supplied[object_id]}
        if table["timeColumn"] is not None:
            spec["time"] = table["timeColumn"]
        table_names[object_id] = table["name"]
        specs[table["name"]] = spec

    relationships = []
    for index, relation in enumerate(config["relations"]):
        relation_path = f"relations[{index}]"
        if relation["definition"]:
            raise SourceConfigError("unsupported_source_v2", relation_path)
        endpoints = []
        for target in (relation["from"], relation["to"]):
            table = table_names[target["objectId"]]
            column = target["column"]
            # v2 splits at the first dot and uses a caller-pinned schema.
            if any("." in part or "->" in part or any(c.isspace() for c in part)
                   for part in (table, column)):
                raise SourceConfigError("unsupported_source_v2", relation_path)
            endpoints.append(f"{table}.{column}")
        relationships.append(" -> ".join(endpoints))

    contract = {
        "contract_version": 2,
        "source_id": config["source_id"],
        "connection": dict(connection),
        "tables": specs,
    }
    if relationships:
        contract["relationships"] = relationships
    if validate(contract):
        raise SourceConfigError("invalid_source_v2", path)
    return {"schema": schema, "config": contract}


def compile_source_config(
    *, source_id, verified_inspect, tables, relations=(), terms=(), source_v2_options=None
) -> dict:
    """Compile wizard Table, Relation, and Term rows into a JSON source config.

    Use the selected rows for Connect or Add, or a single Table for Change Mode.
    The caller extracts these rows from the HTTP envelope and handles version
    mutations. Supply the server's inspect projection with object identity and
    columns, plus primaryKey/uniqueKeys, timeColumns, and cdc where applicable.
    A selected key must match a whole non-null singleton constraint. CDC
    requires positive per-table prerequisite evidence. Time choices must be
    inspected temporal columns, with non-nullability required for incremental.

    The versioned wizard wrapper supports snapshot, schema-qualified identity
    through separate fields, structured relationships, and annotation terms.
    A source_v2 projection is opt-in. Supply independently established
    source_v2_options with schema, a v2 connection declaration, and a tables
    map keyed by object ID with role and (for incremental) overlap_minutes.
    v2 accepts only CDC/incremental, uses one pinned schema with literal table
    names, and has no representation for arbitrary terms or relationship
    definitions. A requested projection that cannot preserve the selections
    raises SourceConfigError. The v2 validator checks compatible projections.
    """
    source_id = _text(source_id, "source_id")
    inspected = _inspected_objects(verified_inspect)
    selections = _sequence(tables, "tables")
    if not selections:
        raise SourceConfigError("empty_selection", "tables")

    compiled_tables = []
    selected_columns = {}
    for index, selection in enumerate(selections):
        path = f"tables[{index}]"
        _fields(selection, {"objectId", "mode", "keyColumn", "timeColumn"}, path)
        object_id = _text(selection["objectId"], f"{path}.objectId")
        if object_id not in inspected:
            raise SourceConfigError("unknown_object", f"{path}.objectId")
        if object_id in selected_columns:
            raise SourceConfigError("duplicate_object", f"{path}.objectId")
        table, selected_columns[object_id] = _table(selection, inspected[object_id], path)
        compiled_tables.append(table)

    config = {
        "format": "db_explorer_source",
        "version": 1,
        "source_id": source_id,
        "engine": "postgres",
        "tables": compiled_tables,
        "relations": _relations(relations, selected_columns),
        "terms": _terms(terms, selected_columns),
    }
    if source_v2_options is not None:
        config["source_v2"] = _compile_source_v2(config, source_v2_options)
    return config
