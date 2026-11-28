"""Prepare the pinned daily aggregate in memory; never admit publication."""
from contextlib import closing
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timezone
import sqlite3
from typing import Literal

from .daily_aggregate import generate_daily_aggregate
from .mart_candidate_gate import FailedMartCandidate, gate_candidate_grain
from .mart_identity import MartDefinitionIdentity, mart_definition_identities


_Event = tuple[str, str, int]
_DailyRow = tuple[str, int, int]


@dataclass(frozen=True)
class DailyAggregateCandidate:
    status: Literal["ready_offline", "failed_candidate"]
    reason: str | None = None
    rows: tuple[_DailyRow, ...] = ()
    publication_allowed: Literal[False] = field(init=False, default=False)
    definition_identity: MartDefinitionIdentity | None = None


def _expected_rows(events: tuple[_Event, ...]) -> tuple[_DailyRow, ...]:
    # Compute independently from the same raw fixture using Python UTC timestamps.
    totals: dict[str, tuple[int, int]] = {}
    for _, timestamp, amount in events:
        try:
            moment = datetime.fromisoformat(timestamp)
        except (TypeError, ValueError):
            raise ValueError("invalid_synthetic_event") from None
        if (moment.tzinfo != timezone.utc or moment.isoformat(timespec="seconds").replace("+00:00", "Z") != timestamp
                or type(amount) is not int or not -(2**63) <= amount < 2**63):
            raise ValueError("invalid_synthetic_event")
        day = moment.date().isoformat()
        count, total = totals.get(day, (0, 0))
        totals[day] = count + 1, total + amount
    return tuple((day, count, total) for day, (count, total) in sorted(totals.items()))


def prepare_daily_aggregate(
    config, name: str, events: tuple[_Event, ...], *, expected_identity: MartDefinitionIdentity | None = None,
) -> DailyAggregateCandidate:
    """Generate, execute and validate one bounded synthetic daily COUNT/SUM candidate."""
    # Match the planned definition before handing the snapshot to the generator.
    try:
        config = deepcopy(config)
        identity = mart_definition_identities(config).get(name) if isinstance(config, dict) else None
        if identity is None:
            return DailyAggregateCandidate("failed_candidate", "aggregate_configuration_refused")
        if expected_identity is not None and (type(expected_identity) is not MartDefinitionIdentity
                                              or expected_identity != identity):
            return DailyAggregateCandidate("failed_candidate", "planned_definition_mismatch")
        model = generate_daily_aggregate(config, name)
    except (TypeError, ValueError, KeyError, RecursionError):
        return DailyAggregateCandidate("failed_candidate", "aggregate_configuration_refused")
    # Reject mismatched artifacts before even opening the local SQL engine.
    if model.name != name or model.definition_identity != identity:
        return DailyAggregateCandidate("failed_candidate", "generated_definition_mismatch")
    if type(events) is not tuple or len(events) > 256:
        return DailyAggregateCandidate("failed_candidate", "synthetic_fixture_limit")
    try:
        expected = _expected_rows(events)
    except (TypeError, ValueError):
        return DailyAggregateCandidate("failed_candidate", "invalid_synthetic_event")

    try:
        with closing(sqlite3.connect(":memory:")) as conn:
            conn.execute("create temp table synthetic_aggregate_events (event_id text primary key not null, "
                         "event_ts_utc text not null, amount_minor integer not null) strict")
            conn.executemany("insert into temp.synthetic_aggregate_events values (?, ?, ?)", events)
            conn.execute("pragma query_only = on")
            cursor = conn.execute(model.sql)
            if tuple(col[0] for col in cursor.description or ()) != ("event_day", "event_count", "amount_minor_sum"):
                return DailyAggregateCandidate("failed_candidate", "unexpected_aggregate_columns")
            # Fetch one extra over the fixed fixture cap to detect an oversized result.
            rows = tuple(cursor.fetchmany(257))
    except sqlite3.Error:
        return DailyAggregateCandidate("failed_candidate", "synthetic_sql_execution_failed")

    if len(rows) > 256 or any(type(day) is not str or type(count) is not int or type(total) is not int
                              for day, count, total in rows):
        return DailyAggregateCandidate("failed_candidate", "invalid_aggregate_rows")

    def compare(_keys):
        # This continuation is only the oracle check, never a publish adapter.
        if rows != expected:
            return DailyAggregateCandidate("failed_candidate", "independent_aggregate_mismatch")
        return DailyAggregateCandidate("ready_offline", rows=rows, definition_identity=identity)

    verdict = gate_candidate_grain(tuple((day,) for day, _, _ in rows), on_unique=compare)
    if isinstance(verdict, FailedMartCandidate):
        return DailyAggregateCandidate(verdict.status, verdict.reason)
    return verdict
