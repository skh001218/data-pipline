"""합성 전월 비교를 독립 전체 원본으로 재생하는 읽기 전용 계약."""
from collections.abc import Mapping
from dataclasses import FrozenInstanceError, fields, replace
from datetime import date, datetime, timezone
from unittest.mock import patch

import pytest

from generalization.cli import _load
from generalization.source_v2 import local_month_comparison_replay as replay
from generalization.source_v2.daily_aggregate_candidate import DailyAggregateCandidate
from generalization.source_v2.local_month_comparison import refresh_synthetic_month_comparison
from test_elp_mart_plan_daily_generation import SYNTHETIC
from test_synthetic_incremental_month_comparison import (
    NOV, DEC, JAN, FEB, MAR, APR, MONTHS, OLD, NEW,
    _daily, _events, _full, _oracle, _plan, _project,
)


def _args(identity):
    return dict(incremental_definition_identity=identity,
                incremental_result_from=DEC, incremental_result_until=APR,
                full_result_from=DEC, full_result_until=APR,
                incremental_observed_from=NOV, incremental_observed_until=APR,
                full_observed_from=NOV, full_observed_until=APR)


def _run(rows, events, identity, **overrides):
    args = _args(identity)
    args.update(overrides)
    return replay.replay_synthetic_month_comparison(
        _load(SYNTHETIC), 'daily_event_totals', events, rows, **args)


def _incremental(events):
    daily = _daily(events)
    prior = _full(_daily(_events(OLD)))
    snapshot = prior.copy()
    result = refresh_synthetic_month_comparison(
        _plan(), daily, prior, result_from=DEC, result_until=APR,
        observed_from=NOV, observed_until=APR)
    assert prior == snapshot and all(prior[m] is r for m, r in snapshot.items())
    assert result[-1] is prior[MAR]
    return daily, {r.month_utc: r for r in result}, prior


def test_real_year_boundary_partial_refresh_replayed_from_separate_full_raw():
    events = _events(NEW)
    daily, rows, prior = _incremental(events)
    snapshot = rows.copy(), prior.copy()
    # 전체 원본에서 별도로 계산한 날짜별 기대값으로 증분 결과부터 검증한다.
    assert tuple(_project(rows[m]) for m in MONTHS) == tuple(_oracle(events, m) for m in MONTHS)
    with patch.object(replay, 'prepare_daily_aggregate', wraps=replay.prepare_daily_aggregate) as prepare, \
         patch.object(replay, 'compare_synthetic_month_amount', wraps=replay.compare_synthetic_month_amount) as calculate:
        reports = _run(rows, tuple(list(events)), daily.definition_identity)
    assert tuple(r.month_utc for r in reports) == MONTHS
    assert all(r.status == 'matched_offline' and r.differing_fields == () for r in reports)
    assert prepare.call_args.args[2] == events
    assert tuple(c.kwargs['month_utc'] for c in calculate.call_args_list) == MONTHS
    assert rows == snapshot[0] and prior == snapshot[1]
    assert all(rows[m] is r for m, r in snapshot[0].items())
    assert all(prior[m] is r for m, r in snapshot[1].items())
    assert {f.name for f in fields(reports[0])} == {'month_utc', 'status', 'differing_fields'}
    with pytest.raises(FrozenInstanceError):
        reports[0].status = 'mismatch_offline'
    print('year_move=2026-12-31->2027-01-01; partial_refresh=Dec,Jan,Feb; replay=Dec,Jan,Feb,Mar; independent_raw_match=True; prior_identity_preserved=True')


def test_tampered_fields_and_absent_month_are_distinct():
    daily, rows, _ = _incremental(_events(NEW))
    rows[JAN] = replace(rows[JAN], current_value=-1, change_rate=None)
    del rows[FEB]
    reports = _run(rows, _events(NEW), daily.definition_identity)
    assert [r.status for r in reports] == ['matched_offline', 'mismatch_offline', 'missing_incremental', 'matched_offline']
    assert reports[1].differing_fields == ('current_value', 'change_rate')
    assert reports[2].differing_fields == ()
    print(f'tampered={reports[1]}; absent={reports[2]}')


@pytest.mark.parametrize(('omit', 'zero', 'start', 'end'), [
    (date(2026, 12, 15), False, NOV, APR), (None, True, NOV, APR),
    (None, False, JAN, APR), (None, False, NOV, date(2027, 1, 15)),
])
def test_normal_none_diagnostics_match_and_are_not_missing_rows(omit, zero, start, end):
    events = _events(NEW, omit=omit, zero_dec=zero)
    daily = _daily(events)
    rows = _full(daily, start=start, end=end)
    reports = _run(rows, events, daily.definition_identity,
                   incremental_observed_from=start, full_observed_from=start,
                   incremental_observed_until=end, full_observed_until=end)
    assert all(r.status == 'matched_offline' for r in reports)
    assert rows[JAN].change_rate is None
    print(f'normal_diagnostic={rows[JAN].status}; matched_offline=True')


class _NoRead(Mapping):
    def __getitem__(self, key):
        pytest.fail('metadata refusal read incremental row')

    def __iter__(self):
        pytest.fail('unexpected incremental scan')

    def __len__(self):
        pytest.fail('unexpected incremental length')


class _NoRawIteration:
    def __iter__(self):
        pytest.fail('definition refusal iterated raw input')


@pytest.mark.parametrize('key', tuple(_args(None)))
def test_missing_metadata_refuses_before_lookup_or_calculation(key):
    identity = _daily(_events(NEW)).definition_identity
    with patch.object(replay, 'compare_synthetic_month_amount') as calculate, \
         patch.object(replay, 'prepare_daily_aggregate') as prepare:
        assert _run(_NoRead(), _NoRawIteration(), identity, **{key: None}) is None
    calculate.assert_not_called()
    prepare.assert_not_called()
    print(f'missing={key}; lookup=0; month_calculation=0')


@pytest.mark.parametrize('overrides', [
    {'full_result_from': JAN}, {'full_result_until': MAR},
    # 양쪽 선언이 같더라도 합성 월 순회 상한을 넘으면 입력 전에 거부한다.
    {'full_result_until': date(2050, 1, 1), 'incremental_result_until': date(2050, 1, 1)},
    {'full_observed_from': DEC}, {'full_observed_until': MAR},
    {'incremental_result_from': date(2026, 12, 2)},
    {'full_result_until': DEC}, {'incremental_observed_until': NOV},
    {'full_observed_from': datetime(2026, 11, 1, tzinfo=timezone.utc)},
    {'incremental_definition_identity': 'unverified'},
])
def test_invalid_or_different_metadata_refuses_before_lookup_or_calculation(overrides):
    identity = _daily(_events(NEW)).definition_identity
    with patch.object(replay, 'compare_synthetic_month_amount') as calculate, \
         patch.object(replay, 'prepare_daily_aggregate') as prepare:
        assert _run(_NoRead(), _NoRawIteration(), identity, **overrides) is None
    calculate.assert_not_called()
    prepare.assert_not_called()


@pytest.mark.parametrize('field', ['source_id', 'mart_name', 'contract_version', 'definition_config_sha256'])
def test_real_definition_mismatch_precedes_raw_iteration_and_row_lookup(field):
    identity = _daily(_events(NEW)).definition_identity
    wrong = replace(identity, **{field: 3 if field == 'contract_version' else 'different'})
    with patch.object(replay, 'prepare_daily_aggregate') as prepare, \
         patch.object(replay, 'compare_synthetic_month_amount') as calculate:
        assert _run(_NoRead(), _NoRawIteration(), wrong) is None
    prepare.assert_not_called()
    calculate.assert_not_called()
    print(f'definition_mismatch={field}; raw_iteration=0; lookup=0; month_calculation=0')


def test_rebuilt_daily_must_retain_preflight_definition():
    daily = _daily(_events(NEW))
    wrong = replace(daily, definition_identity=replace(daily.definition_identity, mart_name='wrong'))
    with patch.object(replay, 'prepare_daily_aggregate', return_value=wrong), \
         patch.object(replay, 'compare_synthetic_month_amount') as calculate:
        assert _run(_NoRead(), _events(NEW), daily.definition_identity) is None
    calculate.assert_not_called()


@pytest.mark.parametrize('bad_raw', [
    (('bad', '2026-10-01T00:00:00+09:00', 1),),
    (('duplicate', '2026-10-01T00:00:00Z', 1), ('duplicate', '2026-10-02T00:00:00Z', 1)),
])
def test_invalid_raw_outside_result_is_not_silently_discarded(bad_raw):
    daily = _daily(_events(NEW))
    with patch.object(replay, 'compare_synthetic_month_amount') as calculate:
        assert _run(_NoRead(), _events(NEW) + bad_raw, daily.definition_identity) is None
    calculate.assert_not_called()


def test_failed_rebuild_and_invalid_incremental_do_not_expose_partial_reports():
    daily, rows, _ = _incremental(_events(NEW))
    with patch.object(replay, 'prepare_daily_aggregate', return_value=DailyAggregateCandidate('failed_candidate')), \
         patch.object(replay, 'compare_synthetic_month_amount') as calculate:
        assert _run(_NoRead(), _events(NEW), daily.definition_identity) is None
    calculate.assert_not_called()
    rows[MAR] = None
    with patch.object(replay, 'compare_synthetic_month_amount') as calculate:
        assert _run(rows, _events(NEW), daily.definition_identity) is None
    calculate.assert_not_called()


@pytest.mark.parametrize(('field', 'value'), [
    ('month_utc', DEC), ('status', 'partial_observation'),
    ('current_value', None), ('previous_value', None), ('change_rate', None),
    ('partial_period', True), ('missing_days', (date(2027, 1, 2),)),
])
def test_each_changed_diagnostic_field_is_named_exactly(field, value):
    daily = _daily(_events(NEW))
    rows = _full(daily)
    rows[JAN] = replace(rows[JAN], **{field: value})
    reports = _run(rows, _events(NEW), daily.definition_identity)
    assert reports[1].status == 'mismatch_offline'
    assert reports[1].differing_fields == (field,)
    assert all(r.status == 'matched_offline' for r in (reports[0], *reports[2:]))


@pytest.mark.parametrize('bad_config', [
    SYNTHETIC.replace(b'FIXTURE_UNUSED', b'OTHER_UNUSED'),
    SYNTHETIC.replace(b'{amount_minor: amount_minor}', b'{amount_minor: unsupported}'),
    SYNTHETIC.replace(b'UTC', b'Asia/Seoul'),
])
def test_full_config_validation_and_actual_digest_precede_raw_iteration(bad_config):
    identity = _daily(_events(NEW)).definition_identity
    with patch.object(replay, 'prepare_daily_aggregate') as prepare, \
         patch.object(replay, 'compare_synthetic_month_amount') as calculate:
        assert replay.replay_synthetic_month_comparison(
            _load(bad_config), 'daily_event_totals', _NoRawIteration(), _NoRead(),
            **_args(identity)) is None
    prepare.assert_not_called()
    calculate.assert_not_called()


class _BoundedRows(Mapping):
    def __init__(self, rows):
        self.rows = rows
        self.lookups = []

    def __getitem__(self, key):
        assert key in MONTHS
        self.lookups.append(key)
        return self.rows[key]

    def __iter__(self):
        pytest.fail('must not scan unrelated incremental months')

    def __len__(self):
        pytest.fail('must not inspect unrelated incremental months')


def test_bounded_once_only_lookups_and_late_failure_preserve_objects():
    daily, rows, prior = _incremental(_events(NEW))
    snapshot = rows.copy(), prior.copy()
    bounded = _BoundedRows(dict(reversed(tuple(rows.items()))))
    with patch.object(replay, 'compare_synthetic_month_amount',
                      side_effect=[rows[DEC], ValueError('invalid_snapshot')]):
        assert _run(bounded, _events(NEW), daily.definition_identity) is None
    assert bounded.lookups == list(MONTHS)
    assert all(rows[m] is r for m, r in snapshot[0].items())
    assert all(prior[m] is r for m, r in snapshot[1].items())
    bounded = _BoundedRows(rows)
    assert all(r.status == 'matched_offline'
               for r in _run(bounded, _events(NEW), daily.definition_identity))
    assert bounded.lookups == list(MONTHS)
    print('bounded_lookups=Dec,Jan,Feb,Mar; late_failure=None; prior_identity_preserved=True')
