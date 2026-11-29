"""Select verified monthly repurchase candidates without applying them."""
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import date

from .aggregate_ratio import AggregateRatio
from .local_repurchase_comparison import (
    SyntheticMonthlyRepurchaseComparison,
    SyntheticRepurchaseDefinition,
    compare_synthetic_monthly_repurchase,
)
from .month_window_boundary import UTCObservationRange

_Rows = Mapping[str, AggregateRatio | None]


@dataclass(frozen=True)
class VerifiedMonthlyRepurchaseRecalculation:
    """Caller attestation for one independently verified full recalculation row."""

    month_utc: str
    definition: SyntheticRepurchaseDefinition
    scope: UTCObservationRange
    complete_through: date
    row: AggregateRatio


class _ComparedFullRows(Mapping[str, AggregateRatio | None]):
    """Capture the exact full-side objects seen by the existing comparator."""

    def __init__(self, rows: _Rows):
        self._rows = rows
        self.snapshot: dict[str, AggregateRatio | None] = {}

    def __getitem__(self, month: str) -> AggregateRatio | None:
        # Defer source access so the comparator can reject invalid evidence first.
        if month not in self.snapshot:
            self.snapshot[month] = self._rows.get(month)
        row = self.snapshot[month]
        if row is None:
            raise KeyError(month)
        return row

    def __iter__(self) -> Iterator[str]:
        return iter(self._rows)

    def __len__(self) -> int:
        return len(self._rows)


def select_synthetic_monthly_repurchase_replacements(
    months_utc: tuple[str, ...], verified: _Rows, full: _Rows,
    verified_full: Mapping[str, VerifiedMonthlyRepurchaseRecalculation], *,
    verified_definition: SyntheticRepurchaseDefinition | None,
    full_definition: SyntheticRepurchaseDefinition | None,
    verified_scope: UTCObservationRange | None, full_scope: UTCObservationRange | None,
    verified_complete_through: date | None, full_complete_through: date | None,
) -> tuple[tuple[str, AggregateRatio], ...]:
    """Return candidate rows only; comparison refusals propagate unchanged."""
    compared = _ComparedFullRows(full)
    reports = compare_synthetic_monthly_repurchase(
        months_utc, verified, compared,
        verified_definition=verified_definition, full_definition=full_definition,
        verified_scope=verified_scope, full_scope=full_scope,
        verified_complete_through=verified_complete_through, full_complete_through=full_complete_through,
    )
    return _replacement_rows(
        reports, compared.snapshot, verified_full, full_definition, full_scope, full_complete_through,
    )


def _replacement_rows(
    reports: tuple[SyntheticMonthlyRepurchaseComparison, ...], compared_full: _Rows,
    verified_full: Mapping[str, VerifiedMonthlyRepurchaseRecalculation],
    full_definition: SyntheticRepurchaseDefinition | None, full_scope: UTCObservationRange | None,
    full_complete_through: date | None,
) -> tuple[tuple[str, AggregateRatio], ...]:
    """Select using the exact full-side rows captured during the comparison."""
    candidates: list[tuple[str, AggregateRatio]] = []
    for report in reports:
        if report.status != 'mismatch_offline':
            continue
        month = report.month_utc
        row = compared_full[month]
        evidence = verified_full.get(month)
        # A mismatch is not verification; even an equal-valued copy is a different row.
        if (row is not None and type(evidence) is VerifiedMonthlyRepurchaseRecalculation
                and evidence.row is row and evidence.month_utc == month
                and evidence.definition == full_definition and evidence.scope == full_scope
                and type(evidence.complete_through) is date
                and evidence.complete_through == full_complete_through):
            candidates.append((month, row))
    return tuple(candidates)
