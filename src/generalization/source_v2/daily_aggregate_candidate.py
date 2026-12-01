"""Prepare the pinned daily aggregate in memory; never admit publication."""
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, timezone
import sqlite3
from typing import Literal

from ._mart_checks import require_check
from .daily_aggregate import _generate_daily_fixture_for_monthly_rollup, generate_daily_aggregate
from .mart_candidate_gate import FailedMartCandidate, gate_candidate_grain
from .object_rank import MartDefinitionIdentity


_Event = tuple[str, str, int]
_DailyRow = tuple[str, int, int]


@dataclass(frozen=True)
class DailyAggregateCandidate:
    status: Literal["ready_offline", "failed_candidate"]
    reason: str | None = None
    rows: tuple[_DailyRow, ...] = ()
    definition_identity: MartDefinitionIdentity | None = None
    publication_allowed: Literal[False] = field(init=False, default=False)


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
    config, name: str, events: tuple[_Event, ...], *, for_monthly_rollup: bool = False,
) -> DailyAggregateCandidate:
    """Generate, execute and validate one bounded synthetic daily COUNT/SUM candidate."""
    try:
        # Only the local monthly caller can opt into its validated single-grain declaration.
        generator = _generate_daily_fixture_for_monthly_rollup if for_monthly_rollup else generate_daily_aggregate
        model = generator(config, name)
    except ValueError:
        return DailyAggregateCandidate("failed_candidate", "aggregate_configuration_refused")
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
        try:
            require_check('daily_raw', rows == expected, 'independent_aggregate_mismatch')
        except ValueError as error:
            return DailyAggregateCandidate("failed_candidate", str(error))
        return DailyAggregateCandidate("ready_offline", rows=rows,
                                       definition_identity=model.definition_identity)

    verdict = gate_candidate_grain(tuple((day,) for day, _, _ in rows), on_unique=compare)
    if isinstance(verdict, FailedMartCandidate):
        return DailyAggregateCandidate(verdict.status, verdict.reason)
    return verdict
