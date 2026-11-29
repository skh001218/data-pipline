"""Compare adjacent UTC months using the checked daily and month-to-date paths."""
from datetime import date, timedelta
from fractions import Fraction

from generalization.source_v2.daily_aggregate_candidate import prepare_daily_aggregate
from generalization.source_v2.previous_period_change import compare_synthetic_month_amount
from generalization.cli import _load
from test_elp_mart_plan_daily_generation import SYNTHETIC


def test_previous_month_change_requires_coverage_and_positive_baseline():
    jan, feb, mar = (date(2026, month, 1) for month in (1, 2, 3))
    zero_day = date(2026, 1, 15)
    scope = {'observed_from': jan, 'observed_until': mar}
    config = _load(SYNTHETIC)

    def checked(first_month_total, *, gap=None):
        # One observation per supplied UTC day. Zero observations are real, not imputed.
        events = tuple((day.isoformat(), f'{day}T00:00:00Z', amount)
                       for offset in range((mar - jan).days)
                       if (day := jan + timedelta(days=offset)) != gap
                       for amount in [first_month_total if day == jan else 160 if day == feb else 0])
        candidate = prepare_daily_aggregate(config, 'daily_event_totals', events)
        assert candidate.status == 'ready_offline'
        return candidate

    daily = checked(120)
    good = compare_synthetic_month_amount(daily, month_utc=feb, **scope)
    assert (good.status, good.previous_value, good.current_value, good.change_rate) == (
        'complete', 120, 160, Fraction(1, 3),
    )
    assert not good.partial_period and not good.publication_allowed
    outside = compare_synthetic_month_amount(daily, month_utc=jan, **scope)
    assert (outside.status, outside.previous_value, outside.current_value, outside.change_rate) == (
        'previous_outside_observation', None, 120, None,
    )
    assert not outside.partial_period

    # Removing an explicitly observed zero leaves the same sum but invalidates comparability.
    for gap in (zero_day, date(2026, 2, 15)):
        result = compare_synthetic_month_amount(checked(120, gap=gap), month_utc=feb, **scope)
        assert result.status == 'partial_observation' and result.partial_period
        assert result.missing_days == (gap,) and result.change_rate is None
    for prior in (0, -120):
        held = compare_synthetic_month_amount(checked(prior), month_utc=feb, **scope)
        assert (held.status, held.previous_value, held.change_rate, held.partial_period) == (
            'previous_value_out_of_scope', prior, None, False,
        )
