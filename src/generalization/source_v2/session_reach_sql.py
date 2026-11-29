"""Generate local unordered reach SQL for preassigned synthetic session keys."""
from dataclasses import dataclass

from .session_reach import _validate_reach_steps


@dataclass(frozen=True)
class SyntheticSessionReachSQL:
    sql: str
    params: tuple[str, ...]
    dialect: str = 'sqlite'
    execution_ready: bool = False


def generate_synthetic_session_reach_sql(*, steps: tuple[str, ...]) -> SyntheticSessionReachSQL:
    """Return (session_key, step, reached) for each session and requested step.

    The fixed TEMP input must contain prevalidated nonempty text keys and actions.
    The caller owns the connection and binds params when executing the SELECT.
    """
    params = tuple(sorted(_validate_reach_steps(steps)))
    # Build placeholder syntax only; step names are always bound as values.
    step_placeholders = ', '.join('(?)' for _ in params)
    sql = f"""WITH requested(step) AS (VALUES {step_placeholders}),
sessions(session_key) AS (
    SELECT DISTINCT session_key COLLATE BINARY FROM temp.synthetic_session_events
)
-- Every observed session gets every requested step, even when no action matches.
SELECT sessions.session_key, requested.step,
       EXISTS (
           SELECT 1 FROM temp.synthetic_session_events AS events
           WHERE events.session_key COLLATE BINARY = sessions.session_key
             AND events.action COLLATE BINARY = requested.step
       ) AS reached
FROM sessions CROSS JOIN requested
ORDER BY sessions.session_key COLLATE BINARY, requested.step COLLATE BINARY"""
    return SyntheticSessionReachSQL(sql=sql, params=params)
