"""Run a declared B3 mart and release rows only after its §5.5 checks."""
from contextlib import closing
from dataclasses import dataclass, field
from datetime import date, datetime
from hashlib import sha256
from pathlib import Path
import sqlite3
from typing import Literal

import yaml

from ..cli import _load
from ._mart_checks import _checks_run, check_return
from .daily_aggregate_candidate import prepare_daily_aggregate
from .local_actor_reach import run_synthetic_actor_reach
from .local_object_rank_refresh import _run_rank_period
from .local_period_to_date import run_synthetic_month_to_date
from .local_raw_day_metrics import run_synthetic_raw_cumulative_sum, run_synthetic_raw_daily_ratio
from .local_sequence_reach import run_synthetic_session_reach
from .mart_candidate_gate import FailedMartCandidate
from .monthly_additive import summarize_synthetic_monthly_additive_with_coverage
from .operator_rules import SYNTHETIC_DAILY_MEASURES
from .recurrence import run_local_monthly_repurchase_with_coverage
from .validator import validate


@dataclass(frozen=True)
class CheckedMart:
    name: str
    op: str
    config_sha256: str
    checks: tuple[str, ...]
    result: object
    publication_allowed: Literal[False] = field(default=False, init=False)


# Closed list of existing executable profiles, each with its input scope and
# required internal checks. The common result-key check runs for every profile.
_REQUIREMENTS = {
    'aggregate_day': ((), ('daily_raw',)),
    'aggregate_month': (('observed_from', 'observed_until'), ('daily_raw', 'additive_rollup', 'monthly_raw')),
    'ratio': (('start_utc', 'end_utc'), ('ratio_zero_denominator', 'ratio_raw')),
    'rank': (('grain', 'period', 'scope', 'history_complete'), ('rank_sql', 'rank_raw')),
    'sequence_ordered': (('history_complete',), ('ordered_actor_raw', 'ordered_cohort_raw', 'ordered_monotone', 'ordered_period_raw')),
    'sequence_session_reach': ((), ('session_reach_raw',)),
    'sequence_actor_reach': (('history_complete',), ('actor_reach_raw',)),
    'recurrence': (('complete_through', 'confirmed_utc_range', 'history_complete'),
                   ('recurrence_eligible', 'recurrence_bound', 'recurrence_raw')),
    'window_cumulative_sum': (('start_utc', 'end_utc'), ('cumulative_raw',)),
    'window_period_to_date': (('days',), ('month_prefix_raw',)),
}


def _profile(mart, path):
    op = mart['op']
    unsupported = set(mart) & {'filter', 'period', 'as_of'}
    if 'by' in mart and op != 'rank':
        unsupported.add('by')
    if unsupported:
        raise ValueError(f'{path}.{min(unsupported)}: unsupported_configured_mart_option')
    if op == 'aggregate':
        if mart['measures'] != list(SYNTHETIC_DAILY_MEASURES):
            raise ValueError(f'{path}.measures: unsupported_configured_mart_measures')
        grains = mart['grains']
        if grains not in (['day'], ['month']):
            raise ValueError(f'{path}.grains: unsupported_configured_mart_grains')
        return f'aggregate_{grains[0]}'
    if op == 'sequence':
        if mart['mode'] == 'ordered':
            return 'sequence_ordered'
        if mart['within'] == 'session':
            return 'sequence_session_reach'
        return 'sequence_actor_reach'
    if op == 'window':
        return f'window_{mart["function"]}'
    return op


def run_configured_mart(config_path: Path, name: str, raw_rows: tuple, **scope) -> CheckedMart:
    """Load one YAML mart and check a bounded raw fixture against its existing semantics.

    Only raw rows and the explicit execution/observation scope can be supplied.
    The selected result and its independent comparisons are produced internally.
    """
    try:
        source = Path(config_path).read_bytes()
        config = _load(source)
        issues = validate(config)
    except (OSError, yaml.YAMLError, UnicodeError, TypeError, ValueError, RecursionError):
        raise ValueError('unreadable_or_invalid_source_config') from None
    if issues:
        raise ValueError(f'{issues[0]["path"]}: {issues[0]["reason"]}')
    if config['connection']['kind'] != 'postgres':
        raise ValueError('connection.kind: unsupported_configured_mart_source_option')
    if type(name) is not str:
        raise ValueError('invalid_mart_name')
    matches = [(i, mart) for i, mart in enumerate(config.get('marts', ())) if mart['name'] == name]
    if len(matches) != 1:
        raise ValueError('marts: configured_mart_not_unique')
    index, mart = matches[0]
    path = f'marts[{index}]'
    for field_name in ('relationships', 'identity_links', 'refresh', 'slack'):
        if config.get(field_name):
            raise ValueError(f'{field_name}: unsupported_configured_mart_source_option')
    profile = _profile(mart, path)
    if profile not in _REQUIREMENTS:
        raise ValueError(f'{path}.op: unsupported_configured_mart_profile')
    options, required = _REQUIREMENTS[profile]
    if set(scope) != set(options):
        raise ValueError(f'{path}: expected_scope_keys={",".join(options)}')
    if type(raw_rows) is not tuple or len(raw_rows) > 256:
        raise ValueError('bounded_raw_rows_required')

    if profile.startswith(('aggregate_', 'window_')) or profile == 'ratio':
        _require_daily_rows(raw_rows)

    seen = set()
    token = _checks_run.set(seen)
    try:
        result, keys = _execute(profile, config, name, raw_rows, scope)
        checks = check_return(keys, required, seen)
    except (sqlite3.Error, OverflowError, TypeError, UnicodeError):
        raise ValueError('invalid_or_unsupported_mart_input') from None
    finally:
        _checks_run.reset(token)
    return CheckedMart(name, mart['op'], sha256(source).hexdigest(), checks, result)


def _execute(profile, config, name, rows, scope):
    if profile == 'aggregate_day':
        result = prepare_daily_aggregate(config, name, rows)
        if result.status != 'ready_offline':
            raise ValueError(result.reason)
        return result.rows, tuple((day,) for day, _, _ in result.rows)
    if profile == 'aggregate_month':
        result = summarize_synthetic_monthly_additive_with_coverage(config, name, rows, **scope)
        return result, tuple((row.month,) for row in result)
    if profile == 'ratio':
        result = run_synthetic_raw_daily_ratio(config, name, rows, **scope)
        return result, tuple((row.day_utc,) for row in result)
    if profile == 'rank':
        result = _run_rank_period(config, name, rows, **scope)
        return result, tuple((scope['period'].start, key) for key, _, _ in result)
    if profile == 'sequence_ordered':
        from .local_actor_sequence_period import _run_ordered_periods

        totals = _run_ordered_periods(config, name, rows, **scope)
        result = tuple(sorted(totals.items()))
        return result, tuple((grain, period.start) for (grain, period), _ in result)
    if profile == 'sequence_session_reach':
        _require_mapping_rows(rows)
        result = run_synthetic_session_reach(config, name, rows)
        return result, tuple((session,) for session, _ in result.rows)
    if profile == 'sequence_actor_reach':
        _require_mapping_rows(rows)
        result = run_synthetic_actor_reach(config, name, rows, **scope)
        keys = tuple(('actor', row.actor) for row in result.actors)
        return result, keys + tuple((row.grain, row.start_utc) for row in result.periods)
    if profile == 'recurrence':
        result = _run_recurrence(config, name, rows, **scope)
        return result, tuple((row.month,) for row in result)
    if profile == 'window_cumulative_sum':
        result = run_synthetic_raw_cumulative_sum(config, name, rows, **scope)
        return result, tuple((row.start_utc, row.as_of_utc) for row in result)
    if profile == 'window_period_to_date':
        result = run_synthetic_month_to_date(config, name, rows, **scope)
        return result, tuple((row.day,) for row in result.rows)
    raise ValueError('unsupported_configured_mart_profile')


def _require_daily_rows(rows):
    if any(type(row) is not tuple or len(row) != 3
           or type(row[0]) is not str or not row[0].strip()
           or type(row[1]) is not str or type(row[2]) is not int for row in rows):
        raise ValueError('invalid_daily_raw_row')


def _require_mapping_rows(rows):
    if any(type(row) is not dict for row in rows):
        raise ValueError('raw_event_mappings_required')


def _run_recurrence(config, name, rows, *, complete_through, confirmed_utc_range, history_complete):
    if (history_complete is not True or type(confirmed_utc_range) is not tuple
            or len(confirmed_utc_range) != 2 or any(type(bound) is not datetime for bound in confirmed_utc_range)):
        raise ValueError('explicit_recurrence_history_and_coverage_required')
    epoch = date(1970, 1, 1)
    earliest = (date.min - epoch).days * 86_400
    latest = ((date.max - epoch).days + 1) * 86_400
    # The same bounded normalized relation used by the prior raw candidate.
    if any(type(row) is not tuple or len(row) != 3
           or type(row[0]) is not str or not row[0].strip()
           or type(row[1]) is not str or not row[1].strip()
           or type(row[2]) is not int or not earliest <= row[2] < latest for row in rows):
        raise ValueError('invalid_recurrence_raw_row')
    with closing(sqlite3.connect(':memory:')) as db:
        db.execute('pragma temp_store = memory')
        db.execute('create temp table synthetic_recurrence_events '
                   '(actor_id text not null, action text not null, event_epoch_s integer not null) strict')
        db.executemany('insert into temp.synthetic_recurrence_events values (?, ?, ?)', rows)
        db.execute('pragma query_only = on')
        result = run_local_monthly_repurchase_with_coverage(
            db, config, name, complete_through=complete_through, confirmed_utc_range=confirmed_utc_range,
        )
    if isinstance(result, FailedMartCandidate):
        raise ValueError(result.reason)
    return result
