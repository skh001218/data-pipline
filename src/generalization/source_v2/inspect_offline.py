"""Synthetic inspect integration only; no connector or CLI registration."""
from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass
import re

from .inspect_decision import decide
from .validator import validate


@dataclass(frozen=True)
class MetadataSnapshot:
    """Internal same-request fixture observations, never a user configuration format.

    foreign_keys contains ordered ((table, columns), (table, columns)) tuples.
    Key duplicates describe only the requested composite tuple, not each field.
    """

    tables: Mapping
    effective_write_capability: bool | None
    foreign_keys: tuple = ()


def _mapping(value):
    return value if isinstance(value, Mapping) else {}


def _requirements(config):
    # Collect literal physical column references only, never parse expressions as SQL.
    specs = {}
    for table, spec in config['tables'].items():
        key = spec['key']
        key = (key,) if isinstance(key, str) else tuple(key)
        columns = dict.fromkeys(key)
        if 'time' in spec:
            columns[spec['time']] = None
        for field in ('mapping', 'events_from', 'measures_from'):
            columns.update(dict.fromkeys(spec.get(field, {}).values()))
        columns.update(dict.fromkeys(spec.get('pii', {})))
        specs[table] = {'role': spec['role'], 'columns': columns, 'key': key}

    references = [endpoint.strip() for rel in config.get('relationships', []) for endpoint in rel.split('->')]
    references.extend(dim for mart in config.get('marts', []) for dim in mart.get('by', []))
    for reference in references:
        match = re.fullmatch(r'([^\s.]+)\.([^\s.]+)', reference)
        if match and match[1] in specs:
            specs[match[1]]['columns'][match[2]] = None
    for spec in specs.values():
        spec['columns'] = tuple(spec['columns'])
    return specs


def _known_endpoint(endpoint, tables):
    # Accept a draft endpoint only if all its columns were actually observed.
    if not (isinstance(endpoint, tuple) and len(endpoint) == 2):
        return False
    table, columns = endpoint
    if not (isinstance(table, str) and isinstance(columns, tuple) and columns
            and all(isinstance(column, str) for column in columns)
            and len(set(columns)) == len(columns)):
        return False
    observed = tables.get(table, {})
    return observed.get('exists') is True and all(
        observed['columns'].get(col, {}).get('exists') is True for col in columns)


def inspect_with_test_provider(config, provider):
    """Exercise N-02 with an in-process test double, not a live metadata provider.

    A future live command must independently enforce authorization, read-only
    privileges, bounded sampling and connection cleanup before providing observations.
    No environment, credentials, or config-selected provider reach this function.
    """
    errors = validate(config)
    report = {'scope': 'synthetic_metadata_only', 'configuration_valid': not errors,
              'execution_ready': False, 'allowed_on_supplied_observations': False,
              'issues': errors, 'tables': {}, 'relationship_drafts': []}
    if errors:
        return report
    request = _requirements(config)
    # Copy the request so a double cannot accidentally modify the requirements being evaluated.
    snapshot = provider(deepcopy(request))
    if not isinstance(snapshot, MetadataSnapshot):
        report['issues'] = [{'path': '$', 'code': 'metadata_snapshot_missing'}]
        return report
    verdict = decide(request, snapshot.tables, snapshot.effective_write_capability)
    report['issues'] = verdict['issues']
    report['allowed_on_supplied_observations'] = verdict['allowed']
    # Display metadata only: no key values, sample rows, credentials or freeform provider payload.
    for name, requirement in request.items():
        table = _mapping(_mapping(snapshot.tables).get(name))
        columns = {}
        for column in requirement['columns']:
            observed = _mapping(_mapping(table.get('columns')).get(column))
            exists, type_name = observed.get('exists'), observed.get('type_name')
            columns[column] = {'exists': exists if type(exists) is bool else None,
                               'type_name': type_name if exists is True and isinstance(type_name, str) else None}
        exists, duplicates = table.get('exists'), table.get('duplicate_keys')
        report['tables'][name] = {'exists': exists if type(exists) is bool else None,
                                 'columns': columns, 'key': list(requirement['key']),
                                 'duplicate_keys': duplicates if type(duplicates) is bool else None}
    if verdict['allowed']:
        report['relationship_drafts'] = _relationship_drafts(snapshot.foreign_keys, report['tables'])
    return report


def _relationship_drafts(foreign_keys, tables):
    """Build review-only drafts from ordered pairs of observed, scoped columns."""
    if not isinstance(foreign_keys, tuple):
        return []
    drafts = []
    seen = set()
    for fk in foreign_keys:
        if not (isinstance(fk, tuple) and len(fk) == 2 and all(
                _known_endpoint(endpoint, tables) for endpoint in fk)):
            continue
        (left, left_cols), (right, right_cols) = fk
        if len(left_cols) != len(right_cols) or fk in seen:
            continue
        seen.add(fk)
        drafts.append({'from_table': left, 'from_columns': list(left_cols),
            'to_table': right, 'to_columns': list(right_cols), 'requires_review': True})
    return drafts
