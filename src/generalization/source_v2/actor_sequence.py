"""Generate a read-only v19 actor-sequence model for fixed synthetic inputs only."""
from dataclasses import dataclass, field

from .validator import assess_safety


@dataclass(frozen=True)
class SyntheticSequenceModel:
    name: str
    sql: str
    execution_ready: bool = False
    # These are fixture semantics, not a calendar or production period decision.
    clock_scope: str = 'synthetic_utc_elapsed_from_first_view'
    exact_window_boundary: str = 'unconfirmed'
    reach_check_sql: str = field(kw_only=True)
    stage_reach_sql: str = field(kw_only=True)
    actor_grain_check_sql: str = field(kw_only=True)


def generate_actor_sequence(config, name: str) -> SyntheticSequenceModel:
    """Generate text only; no output paths, data providers, or SQL execution."""
    if not assess_safety(config)['configuration_valid']:
        raise ValueError('invalid_sequence_configuration')
    matches = [mart for mart in config.get('marts', []) if mart['name'] == name]
    if len(matches) != 1:
        raise ValueError('sequence_mart_not_unique')
    mart = matches[0]
    # Accept only the approved example shape; inputs never become raw SQL fragments.
    within = mart.get('within')
    if (mart.keys() != {'name', 'op', 'mode', 'steps', 'within'}
            or mart['op'] != 'sequence' or mart['mode'] != 'ordered'
            or mart['steps'] != ['view', 'cart', 'order_paid']
            or not isinstance(within, dict) or within.keys() != {'actor', 'days'}
            or within['actor'] is not True or type(within['days']) is not int or within['days'] != 7):
        raise ValueError('unsupported_synthetic_sequence')
    if config['tables'].get('orders', {}).get('events_from', {}).get('order_paid') != 'paid_at':
        raise ValueError('order_paid_declaration_unconfirmed')
    return SyntheticSequenceModel(name, _SQL, reach_check_sql=_REACH_CHECK_SQL,
                                  stage_reach_sql=_STAGE_REACH_SQL,
                                  actor_grain_check_sql=_ACTOR_GRAIN_CHECK_SQL)


# Return only actor IDs that violate the synthetic result's one-row-per-actor grain.
_ACTOR_GRAIN_CHECK_SQL = """select actor_id, count(*) as actor_row_count
from synthetic_actor_sequence_result
group by actor_id
having count(*) > 1
"""


# Aggregate the fixture's one-row-per-actor sequence output into one cohort row.
# A paid event ID can be present for an unresolved boundary or an outside-window event.
_STAGE_REACH_SQL = """select count(start_event_id) as view_reach,
       count(cart_event_id) as cart_reach,
       count(*) filter (where sequence_status = 'reached') as order_paid_reach
from synthetic_actor_sequence_result
"""


# Apply the existing ordered-funnel invariant to same-cohort synthetic actor counts.
# Inputs are non-null totals, with order_paid_reach counting only status 'reached'.
# One row per compared cohort is sufficient; only violations are returned.
_REACH_CHECK_SQL = """select view_reach, cart_reach, order_paid_reach
from synthetic_actor_stage_reach
where order_paid_reach > cart_reach or cart_reach > view_reach
"""


# Only the test-supplied relation is referenced. Its IDs are nonempty ASCII, unique
# per actor; its timestamps are UTC instants. This does not map any physical source.
_SQL = """-- Synthetic fixture only: UTC elapsed hours from first view. Exact day-7 boundary is HOLD.
with events as (
    select actor_id, event_id collate "C" as event_id, action, event_ts_utc
    from synthetic_common_events
    where actor_id is not null and event_id is not null and event_ts_utc is not null
), starts as (
    select distinct on (actor_id) actor_id, event_id, event_ts_utc
    from events
    where action = 'view'
    order by actor_id, event_ts_utc, event_id
)
select s.actor_id, s.event_id as start_event_id, c.event_id as cart_event_id,
       p.event_id as paid_event_id,
       case when p.event_ts_utc is null then 'not_reached'
            when p.event_ts_utc < s.event_ts_utc + interval '168 hours' then 'reached'
            when p.event_ts_utc = s.event_ts_utc + interval '168 hours' then 'boundary_unconfirmed'
            else 'outside_window' end as sequence_status
from starts s
left join lateral (
    select e.event_ts_utc, e.event_id from events e
    where e.actor_id = s.actor_id and e.action = 'cart'
      and (e.event_ts_utc, e.event_id) > (s.event_ts_utc, s.event_id)
    order by e.event_ts_utc, e.event_id limit 1
) c on true
left join lateral (
    select e.event_ts_utc, e.event_id from events e
    where e.actor_id = s.actor_id and e.action = 'order_paid'
      and (e.event_ts_utc, e.event_id) > (c.event_ts_utc, c.event_id)
    order by e.event_ts_utc, e.event_id limit 1
) p on true
"""
