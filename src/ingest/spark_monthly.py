"""4단계 10월 실입력의 기존 일별 Spark 정제를 순차 연결한다. 엔진 기동·DW 게시·재시도는 하지 않는다."""
from datetime import date,timedelta


def prepare_spark_month_candidates(
    backend,spark,*,run_id,reader_id,source_file_id,expected_run_id,
    day_counts,batch_size,allowed_event_types,
):
    """검증된 10월 bronze의 일별 후보와 합계를 반환한다. 실패 시 기존/부분 후보를 보존한다.

    Spark 세션과 실행 자원은 호출자가 소유한다. 이 함수는 기존 일별 처리기를
    재사용하며 실제 실행 허가·메모리 적합성·게시 성공을 대신하지 않는다.
    """
    from lake_io.bronze_runs import active_bronze_run
    from lake_io.staging_reader import validate_staging_name
    from ingest.spark_silver_pipeline import prepare_spark_silver_candidates

    days=[date(2019,10,1)+timedelta(days=i) for i in range(31)]
    expected_days={d.isoformat() for d in days}
    if not isinstance(day_counts,dict) or set(day_counts)!=expected_days:
        raise ValueError('10월 전체 날짜의 명시 입력 행 수가 필요합니다')
    if any(type(n) is not int or n<0 for n in day_counts.values()):
        raise ValueError('입력 행 수는 음이 아닌 정수여야 합니다')
    if type(batch_size) is not int or batch_size<1:
        raise ValueError('batch_size는 양의 정수여야 합니다')
    allowed_event_types=tuple(allowed_event_types)
    validate_staging_name(reader_id)
    run_ids={d:f'{run_id}-{d:%Y%m%d}' for d in days}
    for value in run_ids.values():validate_staging_name(value)
    # 첫 후보 쓰기 전에 공개 run의 출처·버전·월 전체 행 수를 결속한다.
    active=active_bronze_run(backend,source_file_id)
    if (active is None or active.run_id!=expected_run_id
            or active.source_file_id!=source_file_id or active.row_total_verified is not True):
        raise ValueError('검증된 기대 bronze run과 일치하지 않습니다')
    outputs={o.partition:o for o in active.outputs if o.dataset=='bronze_real'}
    if set(outputs)!={f'event_date={d}' for d in expected_days}:
        raise ValueError('bronze 날짜가 10월 전체와 일치하지 않습니다')
    for day in days:
        output=outputs[f'event_date={day.isoformat()}']
        if output.version!=expected_run_id or output.rows!=day_counts[day.isoformat()]:
            raise ValueError('bronze 버전 또는 일별 입력 행 수가 다릅니다')

    totals={k:0 for k in ('input_count','silver_count','quarantine_count','retransmission_count')}
    results={}
    for day in days:
        # 실패를 그대로 전파하여 후속 날짜·자동 재시도·정리/게시를 실행하지 않는다.
        result=prepare_spark_silver_candidates(
            backend,spark,run_id=run_ids[day],reader_id=reader_id,
            source_file_id=source_file_id,expected_run_id=expected_run_id,day=day,
            allowed_event_types=allowed_event_types,
            expected_input_count=day_counts[day.isoformat()],batch_size=batch_size,
        )
        counts=result['quality_counts']
        if (any(type(counts[k]) is not int or counts[k]<0 for k in totals)
                or counts['input_count']!=day_counts[day.isoformat()]
                or counts['input_count']!=sum(counts[k] for k in totals if k!='input_count')):
            raise ValueError('일별 Spark 결과의 행 수 회계가 일치하지 않습니다')
        results[day.isoformat()]=result
        for key in totals:totals[key]+=counts[key]
    return {'month':'2019-10','days':results,'counts':totals,'published':False}
