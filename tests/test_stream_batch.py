"""정규화한 Kafka 배치의 고정 분류 순서와 수신 시각을 확인한다."""
import importlib
import pytest

def test_fixed_classification_keeps_batch_boundary_and_precedence():
    """벽시계 대신 기록된 수신 시각·배치 시작 경계를 사용한다."""
    try:
        module=importlib.import_module('ingest.stream_batch')
    except ModuleNotFoundError:
        pytest.fail('실제 sink가 호출할 배치 분류 커널이 아직 없다')
    records=[
        dict(offset=0,eid='a',t_us=2000000000,kafka_ts_us=2000000000,cat='A',bad=False,gen='g1'),
        dict(offset=1,eid='a',t_us=9000000000,kafka_ts_us=1000000000,cat='A',bad=False,gen='g1'),
        dict(offset=2,eid='a',t_us=100000000,kafka_ts_us=1000000000,cat='A',bad=False,gen='g1'),
        dict(offset=3,eid='late',t_us=100000000,kafka_ts_us=1000000000,cat='A',bad=False,gen='g1'),
        dict(offset=4,eid='bad',t_us=9000000000,kafka_ts_us=1000000000,cat='A',bad=True,gen='g1'),
        dict(offset=5,eid='b',t_us=1001000000,kafka_ts_us=1001000000,cat='A',bad=False,gen='g1'),
    ]
    result=module.classify_stream_batch(records,run_generation='g1',accepted_ids={'prior'},F_prev_us=900000000,max_event_time_us=1500000000,window_us=60000000,horizon_us=600000000,future_tolerance_us=300000000)
    assert result['classifications']=={0:'accepted',1:'future',2:'duplicate',3:'late',4:'malformed',5:'accepted'}
    assert result['F_new_us']==1400000000 and result['max_event_time_us']==2000000000
    assert [r['eid'] for r in result['accepted']]==['a','b']
    assert result['affected_windows_us']=={1980000000,960000000}


# 초 fixture의 시각만 정확히 ×1_000_000으로 올리며 오프셋·분류 정답은 보존한다.
# malformed의 파싱 불가 시각은 새 normalized 계약의 nullable t_us=None으로 표현한다.
# sim의 분류 순서·stage 검사를 근거로 삼되 정답은 직접 적는다.
# 이 고정 메모리 검사는 DB 잠금·장부 skip·finalized·Kafka 복구를 대신하지 않는다.
def _record(offset, **changes):
    return dict(dict(offset=offset, eid='new', t_us=1001000000, kafka_ts_us=1001000000,
                     cat='A', bad=False, gen='g1'), **changes)


def _classify(records, accepted_ids):
    module = importlib.import_module('ingest.stream_batch')
    return module.classify_stream_batch(
        records, run_generation='g1', accepted_ids=accepted_ids,
        F_prev_us=900000000, max_event_time_us=2000000000, window_us=60000000,
        horizon_us=600000000, future_tolerance_us=300000000,
    )


@pytest.mark.parametrize('records, labels', [
    ([], {}),
    ([_record(6, eid='prior'), _record(7, t_us=100000000),
      _record(8, t_us=9000000000),
      _record(9, bad=True, eid=None, t_us=None, cat=None)],
     {6: 'duplicate', 7: 'late', 8: 'future', 9: 'malformed'}),
])
def test_no_acceptance_keeps_boundary_with_existing_max(records, labels):
    """기존 최대 시각이 있어도 신규 수용 없이는 경계를 전진시키지 않는다."""
    from copy import deepcopy
    before = deepcopy(records)
    ids = {'prior'}
    result = _classify(records, ids)
    assert result == dict(classifications=labels, accepted=[],
                          accepted_ids={'prior'}, max_event_time_us=2000000000,
                          F_new_us=900000000, affected_windows_us=set())
    assert records == before and ids == {'prior'}
    assert result['accepted_ids'] is not ids


def test_acceptance_sorts_offsets_and_copies_inputs():
    """수용 출력과 seen 집합은 호출자 입력과 별개이고 기존 최대값은 유지한다."""
    from copy import deepcopy
    records = [_record(11, eid='b'), _record(10, eid='a')]
    before = deepcopy(records)
    ids = {'prior'}
    result = _classify(records, ids)
    assert result == dict(
        classifications={10: 'accepted', 11: 'accepted'},
        accepted=[before[1], before[0]], accepted_ids={'prior', 'a', 'b'},
        max_event_time_us=2000000000, F_new_us=1400000000, affected_windows_us={960000000},
    )
    assert records == before and ids == {'prior'}
    assert result['accepted'][0] is not records[1]
    assert result['accepted'][1] is not records[0]
    assert result['accepted_ids'] is not ids


@pytest.mark.parametrize('api', ['classify_stream_batch', 'validate_stage_range'])
def test_mixed_generation_rejects_whole_batch_without_input_mutation(api):
    """앞 행 수용 가능 여부나 bad 표시와 무관하게 이전 세대 혼입은 실패한다."""
    from copy import deepcopy
    records = [_record(10), _record(11, gen='g0', bad=True,
                                    eid=None, t_us=None, cat=None)]
    before = deepcopy(records)
    ids = {'prior'}
    with pytest.raises(ValueError):
        if api == 'classify_stream_batch':
            _classify(records, ids)
        else:
            importlib.import_module('ingest.stream_batch').validate_stage_range(
                records, run_generation='g1', driver_min=10, driver_max=11,
                driver_count=2, next_offset=10,
            )
    assert records == before and ids == {'prior'}


@pytest.mark.parametrize('records, lo, hi, count, expected', [
    ([], None, None, 0,
     dict(lo=None, hi=None, count=0, next_offset=10)),
    ([_record(11), _record(10)], 10, 11, 2,
     dict(lo=10, hi=11, count=2, next_offset=12)),
])
def test_stage_range_matches_independent_driver_stats(records, lo, hi, count, expected):
    """비영 시작 오프셋과 빈 stage의 다음 오프셋을 확인한다."""
    from copy import deepcopy
    before = deepcopy(records)
    result = importlib.import_module('ingest.stream_batch').validate_stage_range(
        records, run_generation='g1', driver_min=lo, driver_max=hi,
        driver_count=count, next_offset=10,
    )
    assert result == expected
    assert records == before


@pytest.mark.parametrize('offsets, lo, hi, count', [
    ([11, 12], 11, 12, 2),  # 직전 장부와 gap
    ([9, 10], 9, 10, 2),    # 직전 장부와 overlap
    ([10, 12], 10, 12, 3),  # stage 행 누락
    ([10, 11], 10, 11, 3),  # driver count와 범위 불일치
    ([10, 10, 12], 10, 12, 3),  # 갯수·min/max 같아도 중복과 내부 gap
    ([10, 12], 10, 11, 2),  # stage와 driver min/max 불일치
    ([10], None, None, 0),  # 빈 driver 통계와 비어 있지 않은 stage
    ([], 10, 10, 0),        # count 0이면 min/max도 None이어야 함
])
def test_stage_range_rejects_gap_overlap_or_stats_mismatch(offsets, lo, hi, count):
    """stage 및 별도 드라이버 통계가 하나라도 어긋나면 진행을 거부한다."""
    from copy import deepcopy
    records = [_record(offset) for offset in offsets]
    before = deepcopy(records)
    with pytest.raises(ValueError):
        importlib.import_module('ingest.stream_batch').validate_stage_range(
            records, run_generation='g1', driver_min=lo, driver_max=hi,
            driver_count=count, next_offset=10,
        )
    assert records == before


@pytest.mark.parametrize('t_us, label', [
    (480_000_000, 'accepted'), (480_000_001, 'future'),
])
def test_microsecond_future_threshold_is_exact(t_us, label):
    """수신 시각 +5분은 수용하고 정확히 1µs 초과하면 future로 남긴다."""
    from ingest.stream_batch import classify_stream_batch
    row = _record(0, t_us=t_us, kafka_ts_us=180_000_000)
    result = classify_stream_batch(
        [row], run_generation='g1', accepted_ids=set(), F_prev_us=None,
        max_event_time_us=None, window_us=60_000_000, horizon_us=600_000_000,
        future_tolerance_us=300_000_000,
    )
    assert result['classifications'] == {0: label}
    if label == 'future':
        assert result == dict(classifications={0: 'future'}, accepted=[],
                              accepted_ids=set(), max_event_time_us=None,
                              F_new_us=None, affected_windows_us=set())
    else:
        assert result['max_event_time_us'] == 480_000_000
        assert result['F_new_us'] == -120_000_000
        assert result['affected_windows_us'] == {480_000_000}


@pytest.mark.parametrize('boundary_us, label', [
    (119_999_999, 'accepted'), (120_000_000, 'late'),
])
def test_microsecond_window_end_boundary_is_exact(boundary_us, label):
    """창 종료보다 1µs 이른 경계는 수용하고 종료와 같은 경계는 late다."""
    from ingest.stream_batch import classify_stream_batch
    result = classify_stream_batch(
        [_record(0, t_us=119_999_999, kafka_ts_us=180_000_000)],
        run_generation='g1', accepted_ids=set(), F_prev_us=boundary_us,
        max_event_time_us=None, window_us=60_000_000, horizon_us=600_000_000,
        future_tolerance_us=300_000_000,
    )
    assert result['classifications'] == {0: label}
    assert result['F_new_us'] == boundary_us
    assert result['affected_windows_us'] == ({60_000_000} if label == 'accepted' else set())
    assert result['max_event_time_us'] == (119_999_999 if label == 'accepted' else None)


@pytest.mark.parametrize('api', ['classify_stream_batch', 'validate_stage_range'])
@pytest.mark.parametrize('field', ['t_us', 'kafka_ts_us'])
def test_microsecond_record_times_reject_bool(api, field):
    """두 진입점 모두 bool 시각을 epoch 정수로 오인하지 않는다."""
    module = importlib.import_module('ingest.stream_batch')
    rows = [_record(10, **{field: True})]
    with pytest.raises(ValueError):
        if api == 'classify_stream_batch':
            _classify(rows, set())
        else:
            module.validate_stage_range(
                rows, run_generation='g1', driver_min=10, driver_max=10,
                driver_count=1, next_offset=10,
            )
