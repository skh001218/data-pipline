"""Compare verified rollups against counts and sums computed from raw UTC events."""
from collections import Counter
from copy import deepcopy
from dataclasses import replace
from datetime import date

import pytest

from generalization.cli import _load
from generalization.source_v2 import daily_aggregate, daily_aggregate_candidate, monthly_additive
from generalization.source_v2.monthly_additive import (
    summarize_synthetic_monthly_additive,
    summarize_synthetic_monthly_additive_with_coverage,
)
from test_elp_mart_plan_daily_generation import SYNTHETIC


_MONTHLY = SYNTHETIC.replace(b'grains: [day]', b'grains: [month]')

_EVENTS = (
    ('a', '2026-01-31T23:59:58Z', 125),
    ('b', '2026-01-31T23:59:59Z', -25),
    ('c', '2026-02-01T00:00:00Z', 10),
    ('d', '2026-02-03T00:00:00Z', -10),
)


def test_verified_daily_rollup_matches_independent_raw_months():
    # Direct monthly counts and sums; no daily SQL output is used for the oracle.
    counts, amounts = Counter(), Counter()
    for _, timestamp, amount in _EVENTS:
        counts[timestamp[:7]] += 1
        amounts[timestamp[:7]] += amount
    expected = [(month, counts[month], amounts[month]) for month in sorted(counts)]
    result = summarize_synthetic_monthly_additive(_load(SYNTHETIC), 'daily_event_totals', _EVENTS)
    actual = [(row.month.isoformat()[:7], row.event_count, row.amount_minor_sum) for row in result]
    assert actual == expected == [('2026-01', 2, 100), ('2026-02', 2, 0)]
    assert all(not row.publication_allowed for row in result)
    print(f'raw monthly expected={expected}; verified rollup={actual}')


def test_monthly_rollup_rejects_unchecked_daily_rows():
    # Plausible day buckets cannot be passed in place of the original events.
    unchecked = (('2026-01-31', 2, 100), ('2026-02-01', 1, 10), ('2026-02-03', 1, -10))
    with pytest.raises(ValueError, match='^invalid_synthetic_event$') as error:
        summarize_synthetic_monthly_additive(_load(SYNTHETIC), 'daily_event_totals', unchecked)  # type: ignore[arg-type]
    print(f'unchecked daily rows: {error.value}; no monthly result')


@pytest.mark.parametrize('declaration', [SYNTHETIC, _MONTHLY], ids=['day', 'month'])
def test_monthly_rollup_rejects_daily_oracle_mismatch(monkeypatch, declaration):
    original = daily_aggregate_candidate._generate_daily_fixture_for_monthly_rollup

    def wrong_amount(config, name):
        # Change only a fixture result's amount, preserving schema, count and day keys.
        model = original(config, name)
        return replace(model, sql=model.sql.replace('sum("amount_minor")', 'sum("amount_minor") + 1'))

    monkeypatch.setattr(daily_aggregate_candidate, '_generate_daily_fixture_for_monthly_rollup', wrong_amount)
    with pytest.raises(ValueError, match='^independent_aggregate_mismatch$') as error:
        summarize_synthetic_monthly_additive(_load(declaration), 'daily_event_totals', _EVENTS)
    print(f'daily oracle mismatch: {error.value}; no monthly result')
    with pytest.raises(ValueError, match='^independent_aggregate_mismatch$') as coverage_error:
        summarize_synthetic_monthly_additive_with_coverage(
            _load(declaration), 'daily_event_totals', _EVENTS,
            observed_from=date(2026, 1, 1), observed_until=date(2026, 3, 1),
        )
    print(f'coverage daily oracle mismatch: {coverage_error.value}; no monthly result')


def test_attested_coverage_changes_only_flags_for_the_same_events():
    config = _load(SYNTHETIC)
    legacy = summarize_synthetic_monthly_additive(config, 'daily_event_totals', _EVENTS)
    # Exact calendar endpoints cover both months, even though most dates have no events.
    full = summarize_synthetic_monthly_additive_with_coverage(
        config, 'daily_event_totals', _EVENTS, observed_from=date(2026, 1, 1), observed_until=date(2026, 3, 1),
    )
    partial = summarize_synthetic_monthly_additive_with_coverage(
        config, 'daily_event_totals', _EVENTS, observed_from=date(2026, 1, 31), observed_until=date(2026, 2, 4),
    )
    expected = [(row.month, row.event_count, row.amount_minor_sum) for row in legacy]
    for label, result, flags in [('full', full, [False, False]), ('partial', partial, [True, True])]:
        actual = [(row.month, row.event_count, row.amount_minor_sum) for row in result]
        assert actual == expected and [row.partial_period for row in result] == flags
        assert all(not row.publication_allowed for row in result)
        print(f'{label}: totals={[(m.isoformat(), n, a) for m, n, a in actual]}; partial_period={flags}')


@pytest.mark.parametrize(('start', 'end'), [
    (date(2026, 1, 1), date(2026, 2, 3)),
    (date(2026, 2, 1), date(2026, 3, 1)),
])
def test_out_of_range_events_are_rejected_not_clipped(start, end):
    # Feb 3 midnight equals the exclusive upper bound in the first case.
    with pytest.raises(ValueError, match='^daily_row_outside_observation$') as error:
        summarize_synthetic_monthly_additive_with_coverage(
            _load(SYNTHETIC), 'daily_event_totals', _EVENTS, observed_from=start, observed_until=end,
        )
    print(f'[{start}, {end}): {error.value}; no monthly result')


@pytest.mark.parametrize('declaration', [SYNTHETIC, _MONTHLY], ids=['day', 'month'])
@pytest.mark.parametrize(('count_move', 'amount_move'), [(1, 25), (1, 0), (0, 25)])
def test_monthly_rollup_rejects_cross_month_transfers(monkeypatch, declaration, count_move, amount_move):
    config = _load(declaration)
    name = 'daily_event_totals'
    bounds = {'observed_from': date(2026, 1, 31), 'observed_until': date(2026, 2, 4)}
    plain = summarize_synthetic_monthly_additive(config, name, _EVENTS)
    partial = summarize_synthetic_monthly_additive_with_coverage(config, name, _EVENTS, **bounds)
    normal = [(row.event_count, row.amount_minor_sum) for row in plain]
    assert normal == [(2, 100), (2, 0)]
    assert [(row.month, row.event_count, row.amount_minor_sum) for row in plain] == [
        (row.month, row.event_count, row.amount_minor_sum) for row in partial
    ]
    assert [row.partial_period for row in partial] == [True, True]
    original_roll_up = monthly_additive._roll_up

    def shifted(rows):
        # Only the computed monthly output is changed; leave validated daily rows intact.
        jan, feb = original_roll_up(rows)
        mutated = (
            replace(jan, event_count=jan.event_count - count_move, amount_minor_sum=jan.amount_minor_sum - amount_move),
            replace(feb, event_count=feb.event_count + count_move, amount_minor_sum=feb.amount_minor_sum + amount_move),
        )
        shifted_values = [(row.event_count, row.amount_minor_sum) for row in mutated]
        assert tuple(map(sum, zip(*shifted_values))) == tuple(map(sum, zip(*normal))) == (4, 100)
        print(f'normal={normal}; shifted={shifted_values}; unchanged global totals=(4, 100)')
        return mutated

    monkeypatch.setattr(monthly_additive, '_roll_up', shifted)
    with pytest.raises(ValueError, match='^monthly_additive_daily_totals_mismatch$') as plain_error:
        summarize_synthetic_monthly_additive(config, name, _EVENTS)
    with pytest.raises(ValueError, match='^monthly_additive_daily_totals_mismatch$') as partial_error:
        summarize_synthetic_monthly_additive_with_coverage(config, name, _EVENTS, **bounds)
    print(f'plain={plain_error.value}; partial={partial_error.value}; no monthly result')



def test_month_declaration_uses_the_same_checked_local_pipeline(monkeypatch):
    day_config = _load(SYNTHETIC)
    month_config = _load(_MONTHLY)
    baseline = deepcopy(month_config)
    seen = []
    original_validate = daily_aggregate.assess_safety

    def check_original(config):
        # Both queries must validate this declaration itself, not a substituted day declaration.
        assert config == baseline
        report = original_validate(config)
        assert report['configuration_valid'] is True
        seen.append(report['validated_config_sha256'])
        return report

    name = 'daily_event_totals'
    bounds = {'observed_from': date(2026, 1, 31), 'observed_until': date(2026, 2, 4)}
    day = summarize_synthetic_monthly_additive(day_config, name, _EVENTS)
    day_partial = summarize_synthetic_monthly_additive_with_coverage(day_config, name, _EVENTS, **bounds)
    # The existing daily-only generator, used by the preview, still refuses month.
    with pytest.raises(ValueError, match='^unsupported_synthetic_aggregate$'):
        daily_aggregate.generate_daily_aggregate(month_config, name)
    monkeypatch.setattr(daily_aggregate, 'assess_safety', check_original)
    plain = summarize_synthetic_monthly_additive(month_config, name, _EVENTS)
    partial = summarize_synthetic_monthly_additive_with_coverage(month_config, name, _EVENTS, **bounds)
    assert month_config == baseline and len(seen) == 2 and seen[0] == seen[1]
    assert plain == day and partial == day_partial
    assert [(row.event_count, row.amount_minor_sum) for row in plain] == [(2, 100), (2, 0)]
    assert [row.partial_period for row in partial] == [True, True]
    assert all(not row.publication_allowed for row in (*plain, *partial))
    print(f'month plain: {[(r.month.isoformat(), r.event_count, r.amount_minor_sum) for r in plain]}')
    print(f'month partial: {[(r.month.isoformat(), r.event_count, r.amount_minor_sum, r.partial_period) for r in partial]}')
    print('day results identical; month config unchanged and validated twice')


@pytest.mark.parametrize(('label', 'old', 'new'), [
    ('multi_grain', b'[month]', b'[day, month]'),
    ('source', b'source_id: synthetic_daily_aggregate', b'source_id: alternate_source'),
    ('table binding', b'{amount_minor: amount_minor}', b'{amount_minor: another_column}'),
    ('measures', b'[event_count, amount_minor_sum]', b'[event_count]'),
    ('invalid month config', b'contract_version: 2', b'contract_version: 999'),
])
def test_month_declaration_refuses_unsupported_or_invalid_config_before_sql(monkeypatch, label, old, new):
    config = _load(_MONTHLY.replace(old, new))
    # A rejected declaration must not reach the SQLite fixture, even with valid source rows.
    monkeypatch.setattr(daily_aggregate_candidate.sqlite3, 'connect', lambda *_: pytest.fail('SQLite touched'))
    with pytest.raises(ValueError, match='^aggregate_configuration_refused$') as error:
        summarize_synthetic_monthly_additive(config, 'daily_event_totals', _EVENTS)
    with pytest.raises(ValueError, match='^aggregate_configuration_refused$'):
        summarize_synthetic_monthly_additive_with_coverage(
            config, 'daily_event_totals', _EVENTS,
            observed_from=date(2026, 1, 31), observed_until=date(2026, 2, 4),
        )
    print(f'{label}: both queries {error.value}; SQLite not reached')
