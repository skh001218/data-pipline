"""Resolve a registered set of Stage 2 relations from one attested snapshot."""

from dataclasses import asdict, dataclass
from hashlib import sha256
import json

from db_explorer import stage2_silver
from db_explorer.source_first_load import RelationLoad
from db_explorer.source_jobs import SourceJobs
from db_explorer.stage2_source import SourceProvenance, Stage2Source, resolve_stage2_source


def canonical_json(value: object) -> str:
    return json.dumps(value, sort_keys=True, ensure_ascii=True, separators=(',', ':'), allow_nan=False)


def digest_json(value: object) -> str:
    return sha256(canonical_json(value).encode('utf-8')).hexdigest()


@dataclass(frozen=True)
class RegisteredSnapshot:
    sources: dict[str, Stage2Source]
    loads: dict[str, RelationLoad]
    columns: dict[str, dict[str, str]]
    keys: dict[str, str]
    edges: frozenset[tuple[str, str, str, str]]
    job_id: str
    silver_sha256: str

    @property
    def provenance(self) -> tuple[SourceProvenance, ...]:
        return tuple(source.provenance for source in self.sources.values())

    def receipt(self) -> dict:
        return {
            'job_directory': self.job_id, 'silver_sha256': self.silver_sha256,
            'members': [
                {'source': asdict(self.sources[relation].provenance), 'load': asdict(self.loads[relation])}
                for relation in sorted(self.sources)
            ],
        }

    @property
    def snapshot_id(self) -> str:
        return digest_json(self.receipt())

    def projection_arguments(self, relation: str) -> dict:
        load = self.loads[relation]
        return dict(expected_sha256=self.silver_sha256, expected_source_count=load.source_count,
                    expected_bronze_count=load.bronze_count, expected_silver_count=load.silver_count)

    def assert_silver_current(self, relation: str) -> None:
        # Every member was loaded into the same Silver database, so one byte digest covers the set.
        silver = self.sources[relation].artifacts.silver_database
        if sha256(stage2_silver._read_bytes(silver)).hexdigest() != self.silver_sha256:
            raise ValueError('snapshot_silver_changed')


def load_publication_snapshot(jobs: SourceJobs, source_id: str, relations: tuple[str, ...]) -> RegisteredSnapshot:
    """Resolve current metadata, approved key edges and receipt; do not read data rows."""
    snapshot = jobs.read_first_load_snapshot(source_id, relations)
    if snapshot is None:
        raise ValueError('common_snapshot_receipt_required')
    evidences, silver_sha256 = snapshot
    result = evidences[0].result
    version = jobs.store.get(source_id)
    if version is None or any(
        evidence.provenance.version != version.version or evidence.provenance.config_sha256 != version.config_sha256
        for evidence in evidences
    ):
        raise ValueError('snapshot_registration_changed')
    by_id = {ev.provenance.object_id: ev.provenance.relation for ev in evidences}
    edges = set()
    for row in version.config['relations']:
        child, parent = row['from'], row['to']
        if child['objectId'] in by_id and parent['objectId'] in by_id:
            edges.add((by_id[child['objectId']], child['column'], by_id[parent['objectId']], parent['column']))
    loads = {f'{row.schema}.{row.table}': row for row in result.relations}
    sources, columns, keys = {}, {}, {}
    for relation, evidence in zip(relations, evidences, strict=True):
        def first_load(provenance, expected=evidence):
            return expected if provenance == expected.provenance else None

        source = resolve_stage2_source(jobs.store, source_id=source_id, relation=relation,
                                      load_root=jobs.directory, first_load=first_load)
        sources[relation] = source
        table = relation.split('.')[1]
        columns[relation] = {name: field['type_name'] for name, field in source.metadata.tables[table]['columns'].items()}
        (keys[relation],) = loads[relation].key
    return RegisteredSnapshot(sources, loads, columns, keys, frozenset(edges), result.directory.name, silver_sha256)
