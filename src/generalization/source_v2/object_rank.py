"""Generate one no-join event-count rank query for a synthetic SQLite relation."""
from dataclasses import dataclass

from .mart_identity import MartDefinitionIdentity, mart_definition_identities
from .validator import assess_safety


@dataclass(frozen=True)
class SyntheticObjectRank:
    name: str
    sql: str
    params: tuple[int]
    dialect: str = 'sqlite'
    execution_ready: bool = False
    definition_identity: MartDefinitionIdentity | None = None


_TABLE = 'synthetic_rank_events'
_TABLE_CONTRACT = {'role': 'event_stream', 'key': 'event_id', 'time': 'event_ts_utc',
                   'capture': 'cdc', 'mapping': {'object_id': 'object_id'}}
_SPEC = {'op': 'rank', 'measure': 'event_count', 'by': [f'{_TABLE}.object_id']}


def generate_object_rank(config, name: str) -> SyntheticObjectRank:
    """Accept only the pinned fixture key/count binding; bind N as a value."""
    if not assess_safety(config)['configuration_valid']:
        raise ValueError('invalid_rank_configuration')
    matches = [mart for mart in config.get('marts', []) if mart['name'] == name]
    if (config['source_id'] != 'synthetic_object_rank'
            or config['tables'] != {_TABLE: _TABLE_CONTRACT}
            or config.get('relationships') or config.get('identity_links')
            or config.get('definitions')
            or len(matches) != 1 or 'top_n' not in matches[0]
            or {key: value for key, value in matches[0].items() if key != 'top_n'} != {'name': name, **_SPEC}):
        raise ValueError('unsupported_synthetic_rank')
    top_n = matches[0]['top_n']
    # SQLite LIMIT treats negative numbers as unlimited, so reject rather than clamp them.
    if type(top_n) is not int or not 1 <= top_n < 2**63:
        raise ValueError('invalid_synthetic_top_n')
    # Bind the rendered SQL and its parameter to the same declared definition.
    identity = mart_definition_identities(config)[name]
    return SyntheticObjectRank(name, _SQL, (top_n,), definition_identity=identity)


# Count fixture events by their fixed, non-null ASCII key; binary ordering fixes
# synthetic ties without asserting a production collation or metric definition.
_SQL = """-- Synthetic SQLite only; no source, day partition or within mapping.
select "object_id", count(*) as "event_count",
       row_number() over (order by count(*) desc, "object_id" collate binary asc) as "object_rank"
from temp."synthetic_rank_events"
group by "object_id" collate binary
order by "object_rank"
limit ?
"""
