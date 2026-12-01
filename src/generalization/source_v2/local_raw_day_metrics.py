"""Connect fixed raw synthetic UTC events to existing daily metric returns."""
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from fractions import Fraction

from ._mart_checks import require_check
from .cumulative_sum import SyntheticCumulativeSum
from .daily_aggregate_candidate import prepare_daily_aggregate
from .event_refresh_periods import Period, SyntheticEventRefreshPeriods, _month
from .event_time_join_local import _MAX_FIXTURE_ROWS
from .local_daily_ratio import SyntheticDailyRatio, refresh_synthetic_daily_ratio
from .local_day_comparison import refresh_synthetic_cumulative_sum
from .mart_candidate_gate import FailedMartCandidate
from .operator_rules import SYNTHETIC_DAILY_MEASURES
from .output_grain_validation import validate_output_grain
from .validator import validate


@dataclass(frozen=True)
class CumulativeValue:
    start_utc: date
    as_of_utc: date
    observed_value: int | None
    value: int | None
    missing_day_count: int
    partial_period: bool


def _selected(config, name):
    if validate(config):
        raise ValueError('invalid_raw_day_configuration')
    marts = [mart for mart in config.get('marts', []) if mart['name'] == name]
    if len(marts) != 1:
        raise ValueError('raw_day_mart_not_unique')
    return marts[0]


def _plan(start_utc, end_utc):
    if type(start_utc) is not date or type(end_utc) is not date or end_utc < start_utc:
        raise ValueError('invalid_explicit_utc_date_range')
    if (end_utc - start_utc).days >= _MAX_FIXTURE_ROWS:
        raise ValueError('synthetic_fixture_limit')
    days = tuple(date.fromordinal(ordinal)
                 for ordinal in range(start_utc.toordinal(), end_utc.toordinal() + 1))
    try:
        daily = tuple(Period(day, day + timedelta(days=1)) for day in days)
        monthly = tuple(_month(month) for month in sorted({day.replace(day=1) for day in days}))
    except OverflowError:
        raise ValueError('unrepresentable_aggregate_period') from None
    return SyntheticEventRefreshPeriods('ready_offline', day_aggregate=daily, month_aggregate=monthly)


def _daily(config, name, events):
    definition = {**config, 'marts': [{
        'name': name, 'op': 'aggregate', 'grains': ['day'], 'measures': list(SYNTHETIC_DAILY_MEASURES),
    }]}
    result = prepare_daily_aggregate(definition, name, events)
    if result.status != 'ready_offline':
        raise ValueError(result.reason)
    return result


def run_synthetic_raw_cumulative_sum(config, name, events, *, start_utc, end_utc):
    """Calculate declared prefixes from the fixed daily aggregate and check original events."""
    mart = _selected(config, name)
    measure = mart.get('measure')
    if measure not in SYNTHETIC_DAILY_MEASURES or mart != {
        'name': name, 'op': 'window', 'function': 'cumulative_sum', 'measure': measure, 'grains': ['day'],
    }:
        raise ValueError('unsupported_synthetic_cumulative')
    plan = _plan(start_utc, end_utc)
    daily = _daily(config, name, events)
    rows = refresh_synthetic_cumulative_sum(
        plan, daily, start_utc=start_utc, end_utc=end_utc, window_dependency='cumulative_sum',
    )
    if rows is None:
        raise ValueError('independent_raw_cumulative_mismatch')
    raw = tuple((datetime.fromisoformat(timestamp).date(), amount) for _, timestamp, amount in events)
    expected = []
    for offset in range((end_utc - start_utc).days + 1):
        end = start_utc + timedelta(days=offset)
        included = [(day, amount) for day, amount in raw if start_utc <= day <= end]
        observed = (len(included), sum(amount for _, amount in included)) if included else None
        missing = (end - start_utc).days + 1 - len({day for day, _ in included})
        expected.append(SyntheticCumulativeSum(
            start_utc, end, observed, None if missing else observed, missing, bool(missing),
        ))

    def compare(_keys):
        require_check('cumulative_raw', rows == tuple(expected), 'independent_raw_cumulative_mismatch')
        index = SYNTHETIC_DAILY_MEASURES.index(measure)
        return tuple(CumulativeValue(
            row.start_utc, row.as_of_utc,
            row.observed_totals[index] if row.observed_totals is not None else None,
            row.complete_totals[index] if row.complete_totals is not None else None,
            row.missing_day_count, row.partial_period,
        ) for row in rows)

    checked = validate_output_grain(
        ({'start': row.start_utc, 'day': row.as_of_utc} for row in rows),
        grain_columns=('start', 'day'), dimension_columns=(), on_unique=compare,
    )
    if isinstance(checked, FailedMartCandidate):
        raise ValueError(checked.reason)
    return checked


def run_synthetic_raw_daily_ratio(config, name, events, *, start_utc, end_utc):
    """Divide two explicitly named fixture measures at the same UTC day grain."""
    mart = _selected(config, name)
    operands = (mart.get('numerator'), mart.get('denominator'))
    if any(operand not in SYNTHETIC_DAILY_MEASURES for operand in operands) or mart != {
        'name': name, 'op': 'ratio', 'numerator': operands[0], 'denominator': operands[1], 'grains': ['day'],
    }:
        raise ValueError('unsupported_synthetic_daily_ratio')
    plan = _plan(start_utc, end_utc)
    daily = _daily(config, name, events)
    columns = {measure: {} for measure in SYNTHETIC_DAILY_MEASURES}
    for day, count, amount in daily.rows:
        key = date.fromisoformat(day)
        columns['event_count'][key] = count
        columns['amount_minor_sum'][key] = amount
    # This fixed measure pair has no subset/proportion definition.
    rows = refresh_synthetic_daily_ratio(plan, *(columns[key] for key in operands), proportion=False)

    raw = {}
    for _, timestamp, amount in events:
        key = datetime.fromisoformat(timestamp).date()
        raw.setdefault(key, []).append(amount)
    expected = []
    for offset in range((end_utc - start_utc).days + 1):
        key = start_utc + timedelta(days=offset)
        if key not in raw:
            expected.append(SyntheticDailyRatio(key, 'missing_aggregates', None, None, None))
            continue
        values = {'event_count': len(raw[key]), 'amount_minor_sum': sum(raw[key])}
        numerator, denominator = (values[operand] for operand in operands)
        expected.append(SyntheticDailyRatio(
            key, 'zero_denominator' if denominator == 0 else 'computed',
            numerator, denominator, Fraction(numerator, denominator) if denominator else None,
        ))
    require_check('ratio_zero_denominator',
                  rows is not None and all(row.denominator != 0 or row.value is None for row in rows),
                  'non_null_zero_denominator')
    require_check('ratio_raw', rows == tuple(expected), 'independent_raw_daily_ratio_mismatch')
    return rows
