"""Connect locked synthetic repurchase refresh to a single read-only comparison."""
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import date
from functools import cached_property
from pathlib import Path
from typing import Literal

from .aggregate_ratio import AggregateRatio
from .local_repurchase_comparison import (
    SyntheticRepurchaseDefinition,
    compare_synthetic_monthly_repurchase,
    describe_synthetic_repurchase_definition,
)
from .local_repurchase_mismatch import _Mismatches, _mismatch_fields
from .local_repurchase_refresh import (
    LocalRepurchaseRefreshReceipt,
    _Histories,
    _MonthlyRows,
    refresh_synthetic_monthly_repurchase_once,
)
from .local_repurchase_replacement import (
    VerifiedMonthlyRepurchaseRecalculation,
    _ComparedFullRows,
    _replacement_rows,
)
from .month_window_boundary import UTCObservationRange


@dataclass(frozen=True)
class SyntheticMonthlyRepurchaseReconciliation:
    """Local mismatch report and unapplied, independently verified candidates."""

    mismatches: _Mismatches
    candidates: _MonthlyRows


# Explicit local memory receivers receive only UTC months and field names.
_MismatchSink = Callable[[_Mismatches], None]


class _RefreshedRows(Mapping[str, AggregateRatio]):
    """Index refreshed rows only once the comparator accepts definition and scope."""

    def __init__(self, receipt: LocalRepurchaseRefreshReceipt):
        self._receipt = receipt

    @cached_property
    def _index(self) -> dict[str, AggregateRatio]:
        return dict(self._receipt.rows)

    def __getitem__(self, month: str) -> AggregateRatio:
        return self._index[month]

    def __iter__(self) -> Iterator[str]:
        return iter(self._index)

    def __len__(self) -> int:
        return len(self._index)


def refresh_and_reconcile_synthetic_monthly_repurchase(
    config, name: str, prior_rows: _MonthlyRows,
    changed_before: _Histories, changed_after: _Histories, updated_histories: _Histories,
    full: Mapping[str, AggregateRatio | None],
    verified_full: Mapping[str, VerifiedMonthlyRepurchaseRecalculation], *,
    scratch: Path, mart_id: str,
    verified_scope: UTCObservationRange | None,
    full_definition: SyntheticRepurchaseDefinition | None,
    full_scope: UTCObservationRange | None, full_complete_through: date | None,
    complete_through: date | None = None, full_history_confirmed: bool = False,
    on_mismatch: _MismatchSink | None = None,
) -> tuple[
    Literal['ran_offline', 'skipped_overlap'],
    LocalRepurchaseRefreshReceipt | None,
    SyntheticMonthlyRepurchaseReconciliation | None,
]:
    """Preserve the refresh receipt and report on affected UTC months after unlocking.

    on_mismatch is an explicitly supplied local memory sink (e.g. list.append).
    After final return assembly, deliver one immutable tuple of actual numeric
    differences using the existing UTC month and field order; missing rows alone
    never notify. The default is silent. Comparison and notification stay outside
    the existing refresh lock without extending or reacquiring it. Only receiver
    Exception failures are isolated, with no retry, persistence or external send;
    BaseException and existing calculation/validation/assembly errors propagate.
    """
    status, receipt = refresh_synthetic_monthly_repurchase_once(
        config, name, prior_rows, changed_before, changed_after, updated_histories,
        scratch=scratch, mart_id=mart_id, complete_through=complete_through,
        full_history_confirmed=full_history_confirmed,
    )
    if (status == 'skipped_overlap' or receipt is None or receipt.status != 'matched_offline'
            or not receipt.affected_months):
        return status, receipt, None

    # Bind the refreshed side to the actual configuration and cutoff used under the lock.
    definition = describe_synthetic_repurchase_definition(config, name)
    compared_full = _ComparedFullRows(full)
    reports = compare_synthetic_monthly_repurchase(
        receipt.affected_months, _RefreshedRows(receipt), compared_full,
        verified_definition=definition, full_definition=full_definition,
        verified_scope=verified_scope, full_scope=full_scope,
        verified_complete_through=complete_through, full_complete_through=full_complete_through,
    )
    # A removed cohort is absent from the mapping, not a fabricated zero row.
    mismatches = _mismatch_fields(reports)
    result = status, receipt, SyntheticMonthlyRepurchaseReconciliation(
        mismatches,
        _replacement_rows(reports, compared_full.snapshot, verified_full, full_definition,
                          full_scope, full_complete_through),
    )
    # Reuse the single summary after candidates and the final return are assembled.
    # Keep the try boundary around only the explicit local memory receiver call.
    if on_mismatch is not None and mismatches:
        try:
            on_mismatch(mismatches)
        except Exception:
            pass
    return result
