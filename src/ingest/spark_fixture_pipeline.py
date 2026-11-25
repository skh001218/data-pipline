"""소유한 임시 fixture에서 공개 raw·bronze·silver 후보 API를 연결한다."""
from __future__ import annotations


def _fresh_fixture_root(fixture_root):
    """지정 scratch 아래의 정규 경로만 배타 생성하고 기존 루트는 채택하지 않는다."""
    import os
    from pathlib import Path

    scratch = Path('/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch')
    supplied = os.fspath(fixture_root)
    if not isinstance(supplied, str):
        raise ValueError('fixture_root는 WSL 절대 경로여야 합니다')
    root = Path(supplied)
    if (not root.is_absolute() or any(part in {'.', '..', ''} for part in supplied.split('/')[1:])
            or root == scratch or scratch not in root.parents):
        raise ValueError('fixture_root는 지정 scratch 아래의 새 정규 경로여야 합니다')
    # resolve 전후를 비교해 루트뿐 아니라 상위 링크·별칭도 거부한다.
    if root.parent.resolve(strict=True) != root.parent:
        raise ValueError('fixture_root 상위 경로의 링크·별칭은 허용하지 않습니다')
    root.mkdir(mode=0o700, exist_ok=False)
    return root


def prepare_spark_fixture_pipeline(
    spark, *, fixture_root, gzip_bytes, expected_month, day, expected_input_count,
    expected_day_input_count, batch_size, raw_run_id, silver_run_id, reader_id,
    conninfo, max_uncompressed_bytes, max_output_bytes, min_free_bytes,
    gate_memory_limit_bytes, gate_spill_dir_name, gate_max_spill_bytes,
    allowed_event_types,
) -> dict:
    """주입 Spark로 fixture bronze를 활성화하고 최종 게시 없는 silver 후보를 반환한다.

    엔진·비밀·환경 설정은 호출자가 소유한다. 실패한 부분 산출물과 활성화 진단은
    보존하며 재시도·롤백·삭제하지 않는다. 주입 객체로 native 성공을 주장하지 않는다.
    """
    from datetime import date
    from hashlib import sha256
    from io import BytesIO

    from ingest.gzip_archive import open_gzip_csv
    from ingest.resource_budget import check_output_budget
    from ingest.spark_csv_split import prepare_spark_csv_split_candidates
    from ingest.spark_silver_pipeline import prepare_spark_silver_candidates
    from ingest.split_gate import validate_split_staging
    from lake_io import BronzeChecks, DatasetPolicy, LocalBackend, publish_bronze_run
    from lake_io.run_budget import measure_run_outputs
    from lake_io.staging_reader import validate_staging_name
    from lake_io.staging_stats import measure_run_staging

    if type(gzip_bytes) is not bytes:
        raise TypeError('fixture 입력은 bytes여야 합니다')
    for name in (raw_run_id, silver_run_id, reader_id):
        validate_staging_name(name)
    if raw_run_id == silver_run_id:
        raise ValueError('raw·silver run ID는 전체 예산의 분리 측정을 위해 달라야 합니다')
    if isinstance(day, str):
        day = date.fromisoformat(day)
    if type(day) is not date or day.isoformat()[:7] != expected_month:
        raise ValueError('fixture 날짜는 요청한 월에 속해야 합니다')
    if type(expected_day_input_count) is not int or expected_day_input_count < 0:
        raise ValueError('expected_day_input_count는 음이 아닌 정수여야 합니다')

    source_file_id = sha256(gzip_bytes).hexdigest()
    root = _fresh_fixture_root(fixture_root)
    backend = LocalBackend(root, policy=DatasetPolicy('real'))
    backend.data.mkdir()

    def check_total_budget(expected_partitions):
        # raw는 이미 version으로 옮겨졌을 수 있으므로 staging만 합산하지 않는다.
        # run ID를 분리해 raw staging/version과 silver staging을 중복 없이 측정한다.
        raw = measure_run_outputs(
            backend, raw_run_id, expected_partitions=expected_partitions, spill_paths=(),
        )
        silver = measure_run_staging(backend, silver_run_id)
        check_output_budget(
            output_bytes=raw.output_bytes + silver.output_bytes,
            free_bytes=min(raw.free_bytes, silver.free_bytes),
            max_output_bytes=max_output_bytes, min_free_bytes=min_free_bytes,
        )
        return {'raw': raw, 'silver': silver,
                'output_bytes': raw.output_bytes + silver.output_bytes}

    check_total_budget(())
    with BytesIO(gzip_bytes) as compressed:
        with open_gzip_csv(compressed, max_uncompressed_bytes=max_uncompressed_bytes) as stream:
            raw_candidate = prepare_spark_csv_split_candidates(
                backend, spark, stream, run_id=raw_run_id, source_file_id=source_file_id,
                expected_month=expected_month, expected_input_count=expected_input_count,
                batch_size=batch_size, max_output_bytes=max_output_bytes,
                min_free_bytes=min_free_bytes,
            )
    # 압축 context의 정상 종료가 CRC를 증명한 뒤에만 gate와 게시를 허용한다.
    split_gate = validate_split_staging(
        backend, **raw_candidate['split_gate_args'], memory_limit_bytes=gate_memory_limit_bytes,
        spill_dir_name=gate_spill_dir_name, max_spill_bytes=gate_max_spill_bytes,
    )
    # gate의 공개 context가 spill을 정리한 뒤 안정된 출력만 측정한다.
    outputs = {key: value.rows for key, value in split_gate.partitions.items()}
    check_total_budget(outputs)
    publication = publish_bronze_run(
        backend, raw_run_id, source_file_id, outputs=outputs,
        checks=BronzeChecks(
            source_records=split_gate.source_records, crc_ok=True,
            csv_structure_ok=True, header_ok=True, event_ids_unique=True,
        ),
        conninfo=conninfo, max_output_bytes=max_output_bytes, min_free_bytes=min_free_bytes,
        split_gate_passed=True,
    )
    if publication.diagnostics:
        # 활성화가 확인되어도 잠금 해제 등 진단이 있으면 다음 정제 단계로 진행하지 않는다.
        error = RuntimeError('fixture bronze 활성화 후 진단이 발생했습니다')
        # 외부 예외의 원문·표현을 노출하지 않고 고정 단계와 개수만 남긴다.
        error.add_note(f'stage=fixture_bronze_publish diagnostics_count={len(publication.diagnostics)}')
        raise error
    check_total_budget(outputs)
    silver_candidate = prepare_spark_silver_candidates(
        backend, spark, run_id=silver_run_id, reader_id=reader_id,
        source_file_id=source_file_id, expected_run_id=raw_run_id, day=day,
        allowed_event_types=allowed_event_types, expected_input_count=expected_day_input_count,
        batch_size=batch_size,
    )
    budget = check_total_budget(outputs)
    report = {
        'fixture_only': True, 'native_execution': False, 'source_file_id': source_file_id,
        'fixture_root': root, 'raw_stats': raw_candidate['stats'], 'split_gate': split_gate,
        'bronze_run': publication, 'bronze_metadata': publication.run,
        'silver_candidate': silver_candidate, 'paths': silver_candidate['paths'],
        'quality_counts': silver_candidate['quality_counts'], 'output_budget': budget,
        'raw_candidate': raw_candidate,
    }
    # 반환 직전에도 raw version을 포함한 전체 한도를 재확인한다.
    report['output_budget'] = check_total_budget(outputs)
    return report
