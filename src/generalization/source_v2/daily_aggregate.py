"""Generate a read-only daily COUNT/SUM model for one SQLite fixture, never execute it."""
from dataclasses import dataclass
from hashlib import sha256
import json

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
    return _generate_daily_fixture(config, name, allowed_grains=('day',))


def _generate_daily_fixture_for_monthly_rollup(config, name: str) -> SyntheticDailyAggregate:
    """Bind the internal daily query to a validated day or month declaration."""
    return _generate_daily_fixture(config, name, allowed_grains=('day', 'month'))


def _generate_daily_fixture(config, name: str, *, allowed_grains: tuple[str, ...]) -> SyntheticDailyAggregate:
    # Validate and bind the actual caller config, never a rewritten day declaration.
    validation = assess_safety(config)
    if not validation['configuration_valid']:
        raise ValueError('invalid_aggregate_configuration')
    digest = validation.get('validated_config_sha256')
    if 'validated_config_sha256' not in validation:
        # 기준 검증기의 내부 증거와 동일한 정규화로 유효한 원본 설정을 묶는다.
        try:
            raw = json.dumps(config, ensure_ascii=False, sort_keys=True,
                             separators=(',', ':'), allow_nan=False).encode()
        except (TypeError, ValueError, RecursionError):
            raise ValueError('invalid_aggregate_configuration') from None
        digest = sha256(raw).hexdigest()
    if not isinstance(digest, str):
        raise ValueError('invalid_aggregate_configuration')
    matches = [mart for mart in config.get('marts', []) if mart['name'] == name]
    # Reject unverified time/column paths, alternate measures, filters and joins,
    # rather than treating a structurally valid configuration as a SQL expression.
    if (config['source_id'] != 'synthetic_daily_aggregate'
            or config['tables'] != {_TABLE: _TABLE_CONTRACT}
            or config.get('definitions') != {'timezone_for_calendar': 'UTC'}
            or config.get('relationships') or config.get('identity_links')
            or not any(matches == [{'name': name, 'op': 'aggregate', 'grains': [grain], 'measures': _MEASURES}]
                       for grain in allowed_grains)):
        raise ValueError('unsupported_synthetic_aggregate')
    identity = MartDefinitionIdentity(config['source_id'], name, config['contract_version'], digest)
    return SyntheticDailyAggregate(name, _SQL, definition_identity=identity)
