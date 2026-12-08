"""Resolve one registered relation and its attested local first-load artifacts."""

import re
import sqlite3
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType

from generalization.source_v2.inspect_offline import MetadataSnapshot
from nl_mart.source_scope import connected_snapshot

from .source_first_load import CollectionMode, FirstLoadResult, RelationLoad
from .source_jobs import read_collection_status
from .source_store import SourceStore


_SOURCE_ID = re.compile(r"[a-z_][a-z0-9_]{0,62}", re.ASCII)
# Match built-in PostgreSQL format_type spellings. Domain names alone do not
# establish their base type, and time-of-day values do not identify a date.
POSTGRES_TIMESTAMPTZ = re.compile(r"timestamp(?:\([0-6]\))? with time zone")
_DATE = re.compile(rf"date|{POSTGRES_TIMESTAMPTZ.pattern}|timestamp(?:\([0-6]\))? without time zone")
_NUMERIC = re.compile(r"smallint|integer|bigint|real|double precision|numeric(?:\([0-9]{1,4},-?[0-9]{1,4}\))?")
# PostgreSQL renders varchar as character varying in format_type.
_CATEGORY = re.compile(r"text|(?:character varying|varchar)(?:\([1-9][0-9]*\))?")
_LOAD_TABLE = re.compile(r"relation_[1-9][0-9]*")


class Stage2SourceError(ValueError):
    """Stable handoff failure code suitable for returning to a caller."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class SourceProvenance:
    source_id: str
    version: int
    config_sha256: str
    object_id: str
    relation: str


@dataclass(frozen=True)
class FirstLoadEvidence:
    """A trusted collector's binding of the actual result to the registration.

    The producer must capture this binding when it runs the load. A directory
    listing, a job status, or a successful collection timestamp cannot produce it.
    """

    provenance: SourceProvenance
    result: FirstLoadResult = field(repr=False)


@dataclass(frozen=True)
class FirstLoadArtifacts:
    bronze_catalog_name: str
    bronze_catalog: Path
    bronze_warehouse: Path
    bronze_identifier: tuple[str, str]
    silver_database: Path
    silver_table: str


@dataclass(frozen=True)
class Stage2Source:
    provenance: SourceProvenance
    metadata: MetadataSnapshot
    artifacts: FirstLoadArtifacts = field(repr=False)

    def model_context(self) -> dict:
        """Project only the selected relation and its registered column metadata."""
        provenance = self.provenance
        table = provenance.relation.split(".")[1]
        columns = self.metadata.tables[table]["columns"]

        def project(pattern):
            return [
                {"name": name, "type_name": column["type_name"], "nullable": column["nullable"]}
                for name, column in columns.items() if pattern.fullmatch(column["type_name"])
            ]

        context = {
            "source_id": provenance.source_id,
            "version": provenance.version,
            "relation": provenance.relation,
            "date_columns": project(_DATE),
            "numeric_columns": project(_NUMERIC),
        }
        categories = project(_CATEGORY)
        if categories:
            context["categorical_columns"] = categories
        return context


def _metadata(table, allowed_columns) -> MetadataSnapshot:
    columns = {}
    for column in table["columns"]:
        name, type_name, nullable = column["name"], column["type"], column["nullable"]
        if not isinstance(type_name, str) or (nullable is not None and type(nullable) is not bool):
            raise Stage2SourceError("invalid_registered_metadata")
        if name in allowed_columns and any(
            pattern.fullmatch(type_name) for pattern in (_DATE, _NUMERIC, _CATEGORY)
        ):
            columns[name] = MappingProxyType({"exists": True, "type_name": type_name, "nullable": nullable})
    observation = MappingProxyType({"exists": True, "columns": MappingProxyType(columns)})
    # The persisted inspection supplies registered column types. It carries
    # neither current write-capability proof nor the schema of loaded payloads.
    return MetadataSnapshot(MappingProxyType({table["name"]: observation}), effective_write_capability=None)


def _artifacts(evidence, provenance, table, load_root) -> FirstLoadArtifacts:
    if evidence is None:
        raise Stage2SourceError("first_load_evidence_required")
    if not isinstance(evidence, FirstLoadEvidence) or evidence.provenance != provenance:
        raise Stage2SourceError("first_load_evidence_mismatch")
    result = evidence.result
    if (not isinstance(result, FirstLoadResult) or result.status != "loaded"
            or result.baseline_mode != CollectionMode.SNAPSHOT
            or not isinstance(result.relations, tuple)
            or any(not isinstance(row, RelationLoad) for row in result.relations)):
        raise Stage2SourceError("first_load_evidence_mismatch")
    matches = [row for row in result.relations if (row.schema, row.table) == (table["schema"], table["name"])]
    if len(matches) != 1:
        raise Stage2SourceError("first_load_evidence_mismatch")
    row = matches[0]
    key = table["keyColumn"]
    counts = (row.source_count, row.bronze_count, row.silver_count)
    if (row.key != (() if key is None else (key,)) or row.configured_mode != CollectionMode(table["mode"])
            or any(type(count) is not int or count < 0 for count in counts)
            or len(set(counts)) != 1
            or not isinstance(row.target_table, str) or not _LOAD_TABLE.fullmatch(row.target_table)
            or sum(other.target_table == row.target_table for other in result.relations) != 1):
        raise Stage2SourceError("first_load_evidence_mismatch")

    if load_root is None:
        raise Stage2SourceError("first_load_root_required")
    try:
        root = Path(load_root).resolve(strict=True)
        directory = result.directory
        if (isinstance(directory, Path) and directory.is_absolute()
                and directory.parent.resolve(strict=True) == root and not directory.is_symlink()):
            resolved = directory.resolve(strict=True)
            if resolved.parent == root and resolved.is_dir():
                catalog, warehouse, silver = (resolved / name for name in ("catalog.sqlite", "warehouse", "silver.sqlite"))
                if (all(path.resolve(strict=True) == path for path in (catalog, warehouse, silver))
                        and catalog.is_file() and warehouse.is_dir() and silver.is_file()):
                    return FirstLoadArtifacts(
                        bronze_catalog_name="source_first_load",
                        bronze_catalog=catalog,
                        bronze_warehouse=warehouse,
                        bronze_identifier=("bronze", row.target_table),
                        silver_database=silver,
                        silver_table=row.target_table,
                    )
    except (OSError, TypeError, ValueError, RuntimeError):
        pass
    raise Stage2SourceError("first_load_location_unavailable")


def resolve_stage2_source(
    store: SourceStore,
    *,
    source_id: str,
    relation: str,
    load_root: str | Path | None = None,
    first_load: Callable[[SourceProvenance], FirstLoadEvidence | None] | None = None,
) -> Stage2Source:
    """Resolve an exact schema.table selector from the current loaded registration.

    Server code supplies the SourceJobs load root and an artifact evidence lookup.
    SourceJobs currently drops the FirstLoadResult, so its status APIs cannot
    implement that lookup. A version with inherited load state still needs
    evidence explicitly bound to that registration. Pass only model_context()
    to the model and resolve again before later use of the artifact locations.
    """
    if not isinstance(source_id, str) or not _SOURCE_ID.fullmatch(source_id) or not isinstance(relation, str):
        raise Stage2SourceError("invalid_source_selector")
    try:
        scope = connected_snapshot(store, source_id)
        version = store.get(source_id)
        if scope is None or version is None or scope.version != version.version:
            raise Stage2SourceError("source_not_current_and_loaded")
        # Collection telemetry can report a previous version. Only use the
        # exact-version load state here, independently of artifact evidence.
        state, _ = read_collection_status(store, version)
        if state != "active":
            raise Stage2SourceError("source_not_current_and_loaded")
        allowed_columns = dict(scope.tables).get(relation)
        if allowed_columns is None:
            raise Stage2SourceError("relation_not_selected")
        config = version.config
        table = next(item for item in config["tables"] if f'{item["schema"]}.{item["name"]}' == relation)
        object_id = table["objectId"]
        if not isinstance(object_id, str) or not object_id:
            raise Stage2SourceError("invalid_registered_metadata")
        # Validate fields used for matching the result even when evidence is absent.
        CollectionMode(table["mode"])
        if table["keyColumn"] is not None and not isinstance(table["keyColumn"], str):
            raise Stage2SourceError("invalid_registered_metadata")
        metadata = _metadata(table, allowed_columns)
    except Stage2SourceError:
        raise
    except (AttributeError, KeyError, OSError, StopIteration, TypeError, ValueError, sqlite3.Error):
        raise Stage2SourceError("invalid_registered_metadata") from None

    provenance = SourceProvenance(source_id, version.version, version.config_sha256, object_id, relation)
    try:
        evidence = first_load(provenance) if first_load is not None else None
    except Exception:
        raise Stage2SourceError("first_load_evidence_unavailable") from None
    artifacts = _artifacts(evidence, provenance, table, load_root)
    try:
        current = store.get(source_id)
    except (OSError, sqlite3.Error):
        raise Stage2SourceError("source_not_current_and_loaded") from None
    if current != version:
        raise Stage2SourceError("source_not_current_and_loaded")
    return Stage2Source(provenance, metadata, artifacts)
