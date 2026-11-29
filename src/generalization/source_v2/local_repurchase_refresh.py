"""Rebuild affected repurchase cohorts and verify the in-memory candidate."""
from collections.abc import Mapping
from contextlib import closing
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from sqlite3 import connect
from typing import Literal

from .aggregate_ratio import AggregateRatio
from .event_time_join_local import _MAX_FIXTURE_ROWS
from .recurrence import (
    _observed_payments,
    _payment_fixture,
    _repurchase_observation_end,
    run_local_monthly_repurchase,
    select_synthetic_repurchase_refresh_months,
)
from .refresh_overlap import run_synthetic_refresh_once

_Histories = Mapping[str, tuple[int, ...] | None]
_MonthlyRows = tuple[tuple[str, AggregateRatio], ...]


@dataclass(frozen=True)
class LocalRepurchaseRefreshReceipt:
    status: Literal['matched_offline', 'failed_offline', 'mismatch_offline']
    reason: str | None = None
    affected_months: tuple[str, ...] = ()
    rows: _MonthlyRows = ()


def refresh_synthetic_monthly_repurchase(
    config, name: str, prior_rows: _MonthlyRows,
    changed_before: _Histories, changed_after: _Histories, updated_histories: _Histories,
    *, complete_through: date | None = None, full_history_confirmed: bool = False,
) -> LocalRepurchaseRefreshReceipt:
    """Return candidate rows only; the caller owns prior rows and their application.

    Change pairs attest complete pre/post histories for changed customers. The
    separate confirmation attests all post-change customers and their entire
    histories, including before the first payment, through the same UTC day.
    It also attests any empty cohort; neither completeness nor the observation
    end is inferred from the data. Use the same config and cutoff as prior_rows.
    """
    if full_history_confirmed is not True:
        return LocalRepurchaseRefreshReceipt('failed_offline', 'repurchase_history_unconfirmed')
    if len(prior_rows) > _MAX_FIXTURE_ROWS or any(
        len(histories) > _MAX_FIXTURE_ROWS for histories in (changed_before, changed_after, updated_histories)
    ):
        return LocalRepurchaseRefreshReceipt('failed_offline', 'synthetic_fixture_limit')
    try:
        end_s = _repurchase_observation_end(complete_through)
        # Bind target selection and snapshot validation to the same changed-after inputs.
        after = dict(changed_after)
        months = select_synthetic_repurchase_refresh_months(
            changed_before, after, complete_through=complete_through,
        )
        updated_events = _payment_fixture(updated_histories)
        with closing(connect(':memory:')) as connection:
            observed = _observed_payments(connection, end_s, updated_events)
        changed_observed = _observed_by_actor(_payment_fixture(after), end_s)
        for actor in after:
            history = observed.get(actor)
            actual = history[1] if history is not None else set()
            if changed_observed.get(actor, set()) != actual:
                return LocalRepurchaseRefreshReceipt('failed_offline', 'repurchase_changed_history_mismatch')

        selected = set(months)
        actors = {actor for actor, (month, _) in observed.items() if month in selected}
        # Filter by customer, not event month, to retain every follow-up payment.
        affected_rows = _run_fixture(config, name, [row for row in updated_events if row[0] in actors], complete_through)
        untouched = tuple(row for row in prior_rows if row[0] not in selected)
        candidate = tuple(sorted(untouched + affected_rows, key=lambda row: row[0]))
        full = _run_fixture(config, name, updated_events, complete_through)
    except ValueError as error:
        return LocalRepurchaseRefreshReceipt('failed_offline', str(error))
    if candidate != full:
        return LocalRepurchaseRefreshReceipt('mismatch_offline', 'full_recalculation_mismatch', months)
    return LocalRepurchaseRefreshReceipt('matched_offline', affected_months=months, rows=candidate)


def refresh_synthetic_monthly_repurchase_once(
    config, name: str, prior_rows: _MonthlyRows,
    changed_before: _Histories, changed_after: _Histories, updated_histories: _Histories,
    *, scratch: Path, mart_id: str,
    complete_through: date | None = None, full_history_confirmed: bool = False,
) -> tuple[Literal['ran_offline', 'skipped_overlap'], LocalRepurchaseRefreshReceipt | None]:
    """Run under a caller-supplied private lock scope without applying the result.

    Keep lock status separate from the original refresh receipt and propagate
    exceptions unchanged. Contention returns no receipt.
    """
    receipt: LocalRepurchaseRefreshReceipt | None = None

    def refresh() -> None:
        nonlocal receipt
        # Only the lock owner can inspect the payment inputs or run the existing refresh.
        receipt = refresh_synthetic_monthly_repurchase(
            config, name, prior_rows, changed_before, changed_after, updated_histories,
            complete_through=complete_through, full_history_confirmed=full_history_confirmed,
        )

    status = run_synthetic_refresh_once(scratch, mart_id, refresh)
    return status, receipt


def _observed_by_actor(events: list[tuple[str, int]], end_s: int) -> dict[str, set[int]]:
    """Normalize observed timestamps for changed-after snapshot consistency checks."""
    by_actor: dict[str, set[int]] = {}
    for actor, at in events:
        if at < end_s:
            by_actor.setdefault(actor, set()).add(at)
    return by_actor


def _run_fixture(config, name: str, payments: list[tuple[str, int]], cutoff: date | None) -> _MonthlyRows:
    """Prepare a bounded, private memory fixture and run the existing recurrence."""
    with closing(connect(':memory:')) as connection:
        connection.execute('pragma temp_store = memory')
        connection.execute('create temp table synthetic_recurrence_events '
                           '(actor_id text not null, action text not null, event_epoch_s integer not null) strict')
        connection.executemany("insert into temp.synthetic_recurrence_events values (?, 'order_paid', ?)", payments)
        connection.execute('pragma query_only = on')
        return run_local_monthly_repurchase(connection, config, name, complete_through=cutoff)
