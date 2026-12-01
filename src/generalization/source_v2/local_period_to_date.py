"""Run an explicitly configured month-to-date window on bounded synthetic events."""
from dataclasses import dataclass, field
from datetime import date, timedelta
from hashlib import sha256
import json
from typing import Literal

from ._mart_checks import require_check
from .daily_aggregate_candidate import prepare_daily_aggregate
from .mart_candidate_gate import FailedMartCandidate, gate_candidate_grain
from .period_to_date import summarize_synthetic_month_to_date
from .validator import validate


_MEASURES = ('event_count', 'amount_minor_sum')


@dataclass(frozen=True)
class MonthToDateRow:
    day: date
    observed_value: int | None
    value: int | None
    partial_period: bool
    missing_days: tuple[date, ...]


@dataclass(frozen=True)
class MonthToDateCandidate:
    name: str
    definition_config_sha256: str
    rows: tuple[MonthToDateRow, ...]
    publication_allowed: Literal[False] = field(default=False, init=False)


def run_synthetic_month_to_date(config, name, events, *, days):
    """Materialize one declared UTC-day window. Query days are separate from its definition."""
    if validate(config):
        raise ValueError('invalid_window_configuration')
    matches = [mart for mart in config.get('marts', []) if mart['name'] == name]
    if len(matches) != 1:
        raise ValueError('window_mart_not_unique')
    mart = matches[0]
    measure = mart.get('measure')
    if measure not in _MEASURES or mart != {
        'name': name, 'op': 'window', 'grains': ['day'], 'measure': measure,
        'function': 'period_to_date',
    }:
        raise ValueError('unsupported_synthetic_window')
    if type(days) is not tuple or not 1 <= len(days) <= 256 or any(type(day) is not date for day in days):
        raise ValueError('invalid_utc_window_days')
    try:
        encoded = json.dumps(config, ensure_ascii=False, sort_keys=True,
                             separators=(',', ':'), allow_nan=False).encode()
    except (TypeError, ValueError, RecursionError):
        raise ValueError('invalid_window_configuration') from None

    # Compile the window's raw-input dependency to the existing fixed daily plan.
    daily_config = {**config, 'marts': [{
        'name': name, 'op': 'aggregate', 'grains': ['day'], 'measures': list(_MEASURES),
    }]}
    measure_index = _MEASURES.index(measure)

    def calculate(keys):
        daily = prepare_daily_aggregate(daily_config, name, events)
        if daily.status != 'ready_offline':
            raise ValueError(daily.reason)
        rows = []
        for (day,) in sorted(keys):
            result = summarize_synthetic_month_to_date(daily, as_of_utc=day)
            observed = result.observed_totals
            complete = result.complete_totals
            rows.append(MonthToDateRow(
                day, observed[measure_index] if observed is not None else None,
                complete[measure_index] if complete is not None else None,
                result.partial_period, result.missing_days,
            ))
        # The daily engine verifies its own raw aggregation. Check the final
        # month prefix separately, including the presence of every observed day.
        require_check('month_prefix_raw', tuple(rows) == _direct_month_prefixes(events, keys, measure),
                      'independent_month_to_date_mismatch')
        return MonthToDateCandidate(name, sha256(encoded).hexdigest(), tuple(rows))

    result = gate_candidate_grain(tuple((day,) for day in days), on_unique=calculate)
    if isinstance(result, FailedMartCandidate):
        raise ValueError(result.reason)
    return result


def _direct_month_prefixes(events, keys, measure):
    # This runs only after the existing bounded daily engine validated UTC event rows.
    original = tuple((date.fromisoformat(timestamp[:10]), amount) for _, timestamp, amount in events)
    result = []
    for (end,) in sorted(keys):
        start = end.replace(day=1)
        included = [(day, amount) for day, amount in original if start <= day <= end]
        seen = {day for day, _ in included}
        missing = tuple(day for offset in range(end.day)
                        if (day := start + timedelta(days=offset)) not in seen)
        observed = None
        if included:
            observed = len(included) if measure == 'event_count' else sum(amount for _, amount in included)
        result.append(MonthToDateRow(end, observed, None if missing else observed, bool(missing), missing))
    return tuple(result)
