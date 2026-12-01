"""Run the first configured reach window over complete synthetic event history."""
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
import re
from typing import Literal

from ._mart_checks import require_check
from .mart_candidate_gate import FailedMartCandidate, gate_candidate_grain
from .validator import validate

_GRAINS = ('day', 'month')
# The finite datetime domain bounds every possible elapsed event span.
_MAX_DATETIME_SPAN_DAYS = datetime.max.toordinal() - datetime.min.toordinal() + 1
_TIMESTAMP = re.compile(
    r'[0-9]{4}-[0-9]{2}-[0-9]{2}T(?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]'
    r'(?:\.[0-9]{1,6})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])'
)


@dataclass(frozen=True)
class ActorReachRow:
    actor: str
    start_utc: datetime
    flags: tuple[bool, ...]


@dataclass(frozen=True)
class PeriodReachRow:
    grain: str
    start_utc: date
    stage_counts: tuple[int, ...]


@dataclass(frozen=True)
class ActorReachCandidate:
    name: str
    definition_config_sha256: str
    steps: tuple[str, ...]
    actors: tuple[ActorReachRow, ...]
    periods: tuple[PeriodReachRow, ...]
    publication_allowed: Literal[False] = field(default=False, init=False)


def _text(value):
    return type(value) is str and bool(value.strip()) and '\x00' not in value


def _normalize(raw_events, columns):
    if type(raw_events) is not tuple or len(raw_events) > 256:
        raise ValueError('synthetic_reach_event_limit')
    events = []
    for row in raw_events:
        if not isinstance(row, Mapping):
            raise ValueError('invalid_synthetic_reach_event')
        actor, action, timestamp = (row.get(column) for column in columns)
        if not all(map(_text, (actor, action, timestamp))) or not _TIMESTAMP.fullmatch(timestamp):
            raise ValueError('invalid_synthetic_reach_event')
        try:
            at = datetime.fromisoformat(timestamp).astimezone(timezone.utc)
        except (ValueError, OverflowError):
            raise ValueError('invalid_synthetic_reach_event') from None
        events.append((actor, action, at))
    return tuple(events)


def _calculate(events, steps, window, grains):
    starts = {}
    for actor, action, at in sorted(events, key=lambda event: event[2]):
        if action == steps[0]:
            starts.setdefault(actor, at)
    reached = {actor: set() for actor in starts}
    for actor, action, at in events:
        if actor in starts and starts[actor] <= at and at - starts[actor] <= window:
            reached[actor].add(action)
    actors = tuple(ActorReachRow(actor, at, tuple(step in reached[actor] for step in steps))
                   for actor, at in sorted(starts.items()))
    counts = {}
    for row in actors:
        day = row.start_utc.date()
        periods = {'day': day, 'month': day.replace(day=1)}
        for grain in grains:
            counts.setdefault((grain, periods[grain]), Counter()).update(
                step for step, flag in zip(steps, row.flags) if flag
            )
    periods = tuple(PeriodReachRow(grain, day, tuple(counts[grain, day][step] for step in steps))
                    for grain, day in sorted(counts))
    return actors, periods


def _compare(events, steps, window_days, grains, actors, periods):
    # Rescan each actor's original normalized events and count distinct actors per stage.
    expected = {}
    buckets = {}
    for actor in {event[0] for event in events}:
        history = [(action, at) for owner, action, at in events if owner == actor]
        anchor = min((at for action, at in history if action == steps[0]), default=None)
        if anchor is None:
            continue
        flags = tuple(any(action == step and anchor <= at
                          and at - anchor <= window_days for action, at in history)
                      for step in steps)
        expected[actor] = (anchor, flags)
        for grain in grains:
            day = date(anchor.year, anchor.month, anchor.day if grain == 'day' else 1)
            buckets.setdefault((grain, day), []).append(flags)
    expected_counts = {key: tuple(map(sum, zip(*flags))) for key, flags in buckets.items()}
    require_check(
        'actor_reach_raw',
        {row.actor: (row.start_utc, row.flags) for row in actors} == expected
        and {(row.grain, row.start_utc): row.stage_counts for row in periods} == expected_counts,
        'independent_actor_reach_mismatch',
    )


def run_synthetic_actor_reach(config, name, raw_events, *, history_complete):
    """Return reach flags and UTC day/month buckets for actors with a configured start.

    The first configured step anchors the window. The caller certifies that
    the event tuple contains complete synthetic history for the population.
    """
    if validate(config):
        raise ValueError('invalid_sequence_configuration')
    matches = [mart for mart in config.get('marts', []) if mart['name'] == name]
    if len(matches) != 1:
        raise ValueError('sequence_mart_not_unique')
    mart = matches[0]
    scope = mart.get('within')
    if (mart['op'] != 'sequence' or mart.get('mode') != 'reach'
            or not isinstance(scope, dict) or scope.keys() != {'actor', 'days'}
            or mart.keys() - {'name', 'op', 'mode', 'within', 'steps', 'grains'}
            or config.get('definitions', {}).get('timezone_for_calendar', 'UTC') != 'UTC'):
        raise ValueError('unsupported_synthetic_actor_reach_scope_or_options')
    steps = tuple(mart['steps'])
    if len(steps) > 64 or not all(map(_text, steps)):
        raise ValueError('synthetic_reach_step_limit_or_value')
    if history_complete is not True:
        raise ValueError('synthetic_reach_history_incomplete')

    bindings = [
        table for table in config['tables'].values()
        if table['role'] == 'event_stream' and 'time' in table
        and {'actor_id', 'action'} <= table.get('mapping', {}).keys()
    ]
    if len(bindings) != 1:
        raise ValueError('reach_event_stream_binding_not_unique')
    table = bindings[0]
    columns = (table['mapping']['actor_id'], table['mapping']['action'], table['time'])
    if len(set(columns)) != len(columns) or table.get('pii', {}).keys() & set(columns):
        raise ValueError('unsupported_synthetic_reach_mapping')
    events = _normalize(raw_events, columns)
    grains = tuple(mart.get('grains', _GRAINS))
    window = timedelta(days=min(scope['days'], _MAX_DATETIME_SPAN_DAYS))
    try:
        encoded = json.dumps(config, ensure_ascii=False, sort_keys=True,
                             separators=(',', ':'), allow_nan=False).encode()
    except (TypeError, ValueError, RecursionError):
        raise ValueError('invalid_sequence_configuration') from None
    actors, periods = _calculate(events, steps, window, grains)

    def compare(_keys):
        _compare(events, steps, window, grains, actors, periods)
        return ActorReachCandidate(name, sha256(encoded).hexdigest(), steps, actors, periods)

    candidate = gate_candidate_grain(
        tuple(('actor', row.actor) for row in actors)
        + tuple((row.grain, row.start_utc) for row in periods),
        on_unique=compare,
    )
    if isinstance(candidate, FailedMartCandidate):
        raise ValueError(candidate.reason)
    return candidate
