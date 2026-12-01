"""Execute configured session reach on a bounded in-memory event fixture."""
from collections.abc import Mapping
from contextlib import closing
from dataclasses import dataclass, field
from hashlib import sha256
import json
import sqlite3
from typing import Literal

from ._mart_checks import require_check
from .mart_candidate_gate import FailedMartCandidate, gate_candidate_grain
from .validator import validate


@dataclass(frozen=True)
class SessionReachCandidate:
    name: str
    definition_config_sha256: str
    steps: tuple[str, ...]
    rows: tuple[tuple[str, tuple[bool, ...]], ...]
    stage_counts: tuple[int, ...]
    publication_allowed: Literal[False] = field(default=False, init=False)


def _read_session_reach(events, steps):
    # Steps are bound values. The only generated SQL fragments are placeholder expressions.
    flags = ', '.join('max(action = ?)' for _ in steps)
    with closing(sqlite3.connect(':memory:')) as db:
        db.execute('pragma temp_store = memory')
        db.execute('create temp table reach_events (session_key text not null, action text not null)')
        db.executemany('insert into temp.reach_events values (?, ?)', events)
        db.execute('pragma query_only = on')
        return tuple(db.execute(
            f'select session_key, {flags} from temp.reach_events '
            'group by session_key order by session_key collate binary', steps,
        ))


def run_synthetic_session_reach(config, name, raw_events):
    """Return per-session flags and stage counts for one explicitly mapped event stream."""
    if validate(config):
        raise ValueError('invalid_sequence_configuration')
    matches = [mart for mart in config.get('marts', []) if mart['name'] == name]
    if len(matches) != 1:
        raise ValueError('sequence_mart_not_unique')
    mart = matches[0]
    if mart.keys() != {'name', 'op', 'steps', 'mode', 'within'} or (
            mart['op'], mart['mode'], mart['within']) != ('sequence', 'reach', 'session'):
        raise ValueError('unsupported_synthetic_reach_scope_or_options')
    steps = tuple(mart['steps'])
    if len(steps) > 64:
        raise ValueError('synthetic_reach_step_limit')

    bindings = [
        table for table in config['tables'].values()
        if table['role'] == 'event_stream' and {'action', 'session_key'} <= table.get('mapping', {}).keys()
    ]
    if len(bindings) != 1:
        raise ValueError('reach_event_stream_binding_not_unique')
    binding = bindings[0]
    session_col = binding['mapping']['session_key']
    action_col = binding['mapping']['action']
    if session_col == action_col or binding.get('pii', {}).keys() & {session_col, action_col}:
        raise ValueError('unsupported_synthetic_reach_mapping')

    if type(raw_events) is not tuple or len(raw_events) > 256:
        raise ValueError('synthetic_reach_event_limit')
    values = []
    for row in raw_events:
        if not isinstance(row, Mapping):
            raise ValueError('invalid_synthetic_reach_event')
        session, action = row.get(session_col), row.get(action_col)
        if any(type(value) is not str or not value.strip() or '\x00' in value
               for value in (session, action)):
            raise ValueError('invalid_synthetic_reach_event')
        values.append((session, action))

    try:
        encoded = json.dumps(config, ensure_ascii=False, sort_keys=True,
                             separators=(',', ':'), allow_nan=False).encode()
    except (TypeError, ValueError, RecursionError):
        raise ValueError('invalid_sequence_configuration') from None

    try:
        result = _read_session_reach(values, steps)
    except (sqlite3.Error, UnicodeError):
        raise ValueError('synthetic_reach_execution_failed') from None

    def compare(_keys):
        # Scan source rows with Python sets independently of SQL grouping and flags.
        actions = {}
        for session, action in values:
            actions.setdefault(session, set()).add(action)
        expected = tuple((session, *(int(step in reached) for step in steps))
                         for session, reached in sorted(actions.items()))
        if result != expected:
            raise ValueError('independent_reach_mismatch')
        stage_counts = tuple(sum(row[index] for row in result) for index in range(1, len(steps) + 1))
        require_check('session_reach_raw',
                      stage_counts == tuple(
                          sum(step in reached for reached in actions.values()) for step in steps),
                      'independent_reach_mismatch')
        return SessionReachCandidate(
            name, sha256(encoded).hexdigest(), steps,
            tuple((session, tuple(map(bool, flags))) for session, *flags in result),
            stage_counts,
        )

    candidate = gate_candidate_grain(tuple((session,) for session, *_ in result), on_unique=compare)
    if isinstance(candidate, FailedMartCandidate):
        raise ValueError(candidate.reason)
    return candidate
