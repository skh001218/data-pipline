"""Generate a read-only daily COUNT/SUM model for one SQLite fixture, never execute it."""
from dataclasses import dataclass

# Reuse the existing synthetic model identity and canonical validation digest.
from .object_rank import MartDefinitionIdentity
from .validator import assess_safety


@dataclass(frozen=True)
class SyntheticDailyAggregate:
    name: str
    sql: str
    dialect: str = 'sqlite'
    execution_ready: bool = False  # Not a production execution admission.
    definition_identity: MartDefinitionIdentity | None = None


# Exact fixture bindings for the two approved operations. Neither names nor column
# paths from arbitrary config become SQL text. Event amounts are signed integers
# in minor units; this is not a revenue, orders, or production currency definition.
_TABLE = 'synthetic_aggregate_events'
_TABLE_CONTRACT = {'role': 'event_stream', 'key': 'event_id', 'time': 'event_ts_utc',
                   'capture': 'cdc', 'measures_from': {'amount_minor': 'amount_minor'}}
_MEASURES = ['event_count', 'amount_minor_sum']
_SQL = """-- Synthetic SQLite only: the fixture supplies canonical UTC timestamps.
select date("event_ts_utc") as "event_day",
       count(*) as "event_count",
       sum("amount_minor") as "amount_minor_sum"
from temp."synthetic_aggregate_events"
group by date("event_ts_utc")
order by "event_day"
"""


def generate_daily_aggregate(config, name: str) -> SyntheticDailyAggregate:
    """Validate existing v2 settings, then select only the fixed one-table model."""
    validation = assess_safety(config)
    digest = validation.get('validated_config_sha256')
    if not validation['configuration_valid'] or not isinstance(digest, str):
        raise ValueError('invalid_aggregate_configuration')
    matches = [mart for mart in config.get('marts', []) if mart['name'] == name]
    # Reject unverified time/column paths, alternate measures, filters and joins,
    # rather than treating a structurally valid configuration as a SQL expression.
    if (config['source_id'] != 'synthetic_daily_aggregate'
            or config['tables'] != {_TABLE: _TABLE_CONTRACT}
            or config.get('definitions') != {'timezone_for_calendar': 'UTC'}
            or config.get('relationships') or config.get('identity_links')
            or matches != [{'name': name, 'op': 'aggregate', 'grains': ['day'], 'measures': _MEASURES}]):
        raise ValueError('unsupported_synthetic_aggregate')
    identity = MartDefinitionIdentity(config['source_id'], name, config['contract_version'], digest)
    return SyntheticDailyAggregate(name, _SQL, definition_identity=identity)
