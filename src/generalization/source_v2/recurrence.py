"""Generate the pinned v19 first-payment recurrence for one synthetic SQLite input."""
from calendar import monthrange
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import TYPE_CHECKING

from .aggregate_ratio import AggregateRatio, divide_aggregates
from .validator import assess_safety

if TYPE_CHECKING:
    from sqlite3 import Connection


@dataclass(frozen=True)
class SyntheticRepurchase:
    name: str
    sql: str
    params: tuple[int, int]
    dialect: str = 'sqlite'
    execution_ready: bool = False  # The caller attests fixture coverage only.


_SPEC = {'op': 'recurrence', 'start': {'action': 'order_paid', 'first': True},
         'again': {'action': 'order_paid'}, 'cohort_grain': 'month'}
_EPOCH = date(1970, 1, 1)
_SECONDS_PER_DAY = 86400
# Keep both the bound day-to-second conversion and the latest UTC deadline in SQLite INTEGER.
_LAST_UTC_SECOND = (1 + (date.max - _EPOCH).days) * _SECONDS_PER_DAY - 1
_MAX_WINDOW_DAYS = ((1 << 63) - 1 - _LAST_UTC_SECOND) // _SECONDS_PER_DAY


@dataclass(frozen=True)
class SyntheticRepurchasePreview:
    name: str
    sql: str
    window_days: int
    dialect: str = 'sqlite'


def generate_repurchase_preview(config, name: str) -> SyntheticRepurchasePreview:
    """Render checked synthetic SQL without constructing executable parameters."""
    if not assess_safety(config)['configuration_valid']:
        raise ValueError('invalid_recurrence_configuration')
    matches = [mart for mart in config.get('marts', []) if mart['name'] == name]
    # The exact supported shape also excludes filters, joins or alternative semantics.
    if (len(matches) != 1
            or {key: value for key, value in matches[0].items() if key != 'within_days'}
            != {'name': name, **_SPEC}
            or matches[0]['start']['first'] is not True
            or config.get('definitions', {}).get('timezone_for_calendar') != 'UTC'):
        raise ValueError('unsupported_synthetic_recurrence')
    # Only one explicitly configured positive, representable duration can run locally.
    days = matches[0].get('within_days')
    if (not isinstance(days, list) or len(days) != 1
            or type(days[0]) is not int or not 1 <= days[0] <= _MAX_WINDOW_DAYS):
        raise ValueError('invalid_repurchase_within_days')
    if config['tables'].get('orders', {}).get('events_from', {}).get('order_paid') != 'paid_at':
        raise ValueError('order_paid_declaration_unconfirmed')
    return SyntheticRepurchasePreview(name, _SQL, days[0])


def generate_repurchase(config, name: str, *, complete_through: date | None = None) -> SyntheticRepurchase:
    """Bind the validated template for a caller-owned synthetic fixture.

    The caller attests a last complete UTC day and full pre-first-payment
    history. The executable binding never infers either from event timestamps.
    """
    model = generate_repurchase_preview(config, name)
    if type(complete_through) is not date or complete_through == date.max:
        raise ValueError('observation_end_unconfirmed')
    midnight = complete_through + timedelta(days=1)
    end_s = (midnight - _EPOCH).days * _SECONDS_PER_DAY
    return SyntheticRepurchase(model.name, model.sql, (end_s, model.window_days), dialect=model.dialect)


# Column order of the existing customer-level SELECT.
_RecurrenceRow = tuple[str, str, int, int | None, str]


def _monthly_repurchase_ratio(numerator: int, denominator: int) -> AggregateRatio:
    # The shared ratio guard covers positive denominators; 0/0 stays undefined.
    if denominator == 0 and numerator > 0:
        raise ValueError('proportion_out_of_range')
    return divide_aggregates(numerator, denominator, proportion=True)


def summarize_monthly_repurchase(rows: Iterable[_RecurrenceRow]) -> tuple[tuple[str, AggregateRatio], ...]:
    """Summarize existing customer outcomes by cohort month without reading data."""
    totals: dict[str, tuple[int, int]] = {}
    seen: set[str] = set()
    expected = {(0, None): 'observation_insufficient', (1, 0): 'not_repeated', (1, 1): 'repeated'}
    for actor, month, eligible, repeated, status in rows:
        # The generator emits exactly one outcome per customer, including insufficient history.
        if actor in seen:
            raise ValueError('duplicate_recurrence_customer')
        seen.add(actor)
        if type(eligible) is not int or (repeated is not None and type(repeated) is not int) or (
                (eligible, repeated) not in expected or expected[(eligible, repeated)] != status):
            raise ValueError('invalid_recurrence_outcome')
        numerator, denominator = totals.get(month, (0, 0))
        totals[month] = (numerator + (repeated or 0), denominator + eligible)
    # Keep observed months with zero eligible customers; the shared rule yields None, not 0.
    return tuple((month, _monthly_repurchase_ratio(numerator, denominator))
                 for month, (numerator, denominator) in sorted(totals.items()))


def run_local_monthly_repurchase(
    connection: 'Connection', config, name: str, *, complete_through: date | None = None,
) -> tuple[tuple[str, AggregateRatio], ...]:
    """Return validated monthly outcomes from a caller-owned SQLite memory fixture.

    The caller supplies the synthetic TEMP input and owns connection setup and lifetime.
    This path does not open a database or change the connection's configuration.
    """
    model = generate_repurchase(config, name, complete_through=complete_through)
    cursor = connection.execute(model.sql, model.params)
    try:
        # The existing summarizer validates all customer rows and monthly ratios before returning.
        return summarize_monthly_repurchase(cursor)
    finally:
        cursor.close()


@dataclass(frozen=True)
class MonthlyRepurchaseCoverage:
    month: str
    ratio: AggregateRatio
    partial_period: bool | None  # None means the caller did not attest a range.


def run_local_monthly_repurchase_with_coverage(
    connection: 'Connection', config, name: str, *, complete_through: date | None = None,
    confirmed_utc_range: tuple[datetime, datetime] | None = None,
) -> tuple[MonthlyRepurchaseCoverage, ...]:
    """Annotate existing results with caller-attested UTC coverage [start, end).

    This range is metadata only. It is not inferred from the events and is
    independent of complete_through, which controls customer eligibility.
    """
    if confirmed_utc_range is not None:
        start, end = confirmed_utc_range
        if any(not isinstance(bound, datetime) or bound.utcoffset() != timedelta(0)
               for bound in (start, end)) or start >= end:
            raise ValueError('invalid_repurchase_coverage')
        confirmed_utc_range = (start.astimezone(timezone.utc), end.astimezone(timezone.utc))
    return tuple(
        MonthlyRepurchaseCoverage(month, ratio, _partial_cohort_month(month, confirmed_utc_range))
        for month, ratio in run_local_monthly_repurchase(connection, config, name, complete_through=complete_through)
    )


def _partial_cohort_month(month: str, bounds: tuple[datetime, datetime] | None) -> bool | None:
    if bounds is None:
        return None
    start, end = bounds
    first = datetime.fromisoformat(f'{month}-01').replace(tzinfo=timezone.utc)
    last_day = first.date().replace(day=monthrange(first.year, first.month)[1])
    # An exclusive end anywhere on the last day does not cover that full day.
    return start > first or end.date() <= last_day


# Fixture timestamps are whole UTC Unix seconds. This query does not map source
# records: only already-normalized order_paid events enter the cohort.
_SQL = """-- Synthetic SQLite only. The observation end is bound and exclusive.
with bounds(observation_end, window_days) as (values (?, ?)),
paid as (
    select actor_id, event_epoch_s from temp."synthetic_recurrence_events"
    where action = 'order_paid' and event_epoch_s < (select observation_end from bounds)
), first_paid as (
    select actor_id, min(event_epoch_s) as first_at
    from paid group by actor_id
), windows as (
    select actor_id, first_at, first_at + (select window_days from bounds) * 86400 as last_at
    from first_paid
), outcomes as (
    select w.actor_id, w.first_at,
           case
             -- The included last instant cannot equal the excluded observation end.
             when w.last_at >= (select observation_end from bounds) then null
             when exists (select 1 from paid p where p.actor_id = w.actor_id
                          and p.event_epoch_s > w.first_at and p.event_epoch_s <= w.last_at) then 1
             else 0
           end as repeated
    from windows w
)
select actor_id, strftime('%Y-%m', first_at, 'unixepoch') as cohort_month,
       repeated is not null as denominator_eligible, repeated,
       case when repeated is null then 'observation_insufficient'
            when repeated = 1 then 'repeated' else 'not_repeated' end as recurrence_status
from outcomes order by actor_id
"""
