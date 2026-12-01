"""Generate one no-join event-count rank query for a synthetic SQLite relation."""
from dataclasses import dataclass
from hashlib import sha256
import json

from .validator import assess_safety


@dataclass(frozen=True)
class MartDefinitionIdentity:
    """Bind only this rank render to a declaration, never to execution approval."""

    source_id: str
    mart_name: str
    contract_version: int
    definition_config_sha256: str


@dataclass(frozen=True)
class SyntheticObjectRank:
    name: str
    sql: str
    params: tuple[int]
    dialect: str = 'sqlite'
    execution_ready: bool = False
    definition_identity: MartDefinitionIdentity | None = None

    @property
    def rank_check_sql(self) -> str:
        """Return a check for caller-materialized rows; bind it with the same params."""
        return _RANK_CHECK_SQL


_TABLE = 'synthetic_rank_events'
_TABLE_CONTRACT = {'role': 'event_stream', 'key': 'event_id', 'time': 'event_ts_utc',
                   'capture': 'cdc', 'mapping': {'object_id': 'object_id'}}
_SPEC = {'op': 'rank', 'measure': 'event_count', 'by': [f'{_TABLE}.object_id']}


def generate_object_rank(config, name: str) -> SyntheticObjectRank:
    """Accept only the pinned fixture key/count binding; bind N as a value."""
    validation = assess_safety(config)
    if not validation['configuration_valid']:
        raise ValueError('invalid_rank_configuration')
    digest = validation.get('validated_config_sha256')
    if 'validated_config_sha256' not in validation:
        # 기준 검증기는 해시를 내부 증거에만 사용하므로 같은 인코딩으로 정의를 묶는다.
        try:
            encoded = json.dumps(config, ensure_ascii=False, sort_keys=True,
                                 separators=(',', ':'), allow_nan=False).encode()
        except (TypeError, ValueError, RecursionError):
            raise ValueError('invalid_rank_configuration') from None
        digest = sha256(encoded).hexdigest()
    if not isinstance(digest, str):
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
    identity = MartDefinitionIdentity(config['source_id'], name, config['contract_version'], digest)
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


# Return independent violations over the caller's materialized synthetic rank rows.
# Distinct integer ranks with endpoints 1 and row_count must fill that interval.
# Use the same explicit BINARY comparison as the ranking query for product keys.
_RANK_CHECK_SQL = """-- Synthetic SQLite only; bind the same top_n as the rank query.
with stats as (
    select count(*) as row_count, count(distinct "object_rank") as distinct_ranks,
           min("object_rank") as first_rank, max("object_rank") as last_rank,
           count(case when typeof("object_rank") = 'integer' then 1 end) as integer_ranks
    from temp."synthetic_rank_results"
)
select 'rank_not_contiguous' as violation from stats
where row_count > 0 and (integer_ranks <> row_count or distinct_ranks <> row_count
                        or first_rank <> 1 or last_rank <> row_count)
union all
select 'rank_limit_exceeded' from stats where row_count > ?
union all
select 'rank_duplicate_object_id'
where exists (
    select 1 from temp."synthetic_rank_results"
    group by "object_id" collate binary having count(*) > 1
)
"""
