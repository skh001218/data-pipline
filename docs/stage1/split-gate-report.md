# v13 bronze 게시 전 DuckDB 게이트

승인된 v13 기획서 6.1a의 합계·전역 식별자·물리 스키마 계약을 검사한다. 검토 중인 bronze writer를 가져오지 않았으며, 독립 Arrow 픽스처를 실제 Parquet로 쓴 뒤 DuckDB에서 읽어 확인했다.

## API와 검사 범위

- `ingest.split_gate.validate_split_staging(backend, run_id, source_file_id, *, expected_source_records, expected_partitions, memory_limit_bytes, spill_dir_name, max_spill_bytes)`를 호출한다. `expected_partitions`는 `(dataset, partition)`을 양의 정수 `rows`와 `file_count` 속성을 가진 값에 매핑한다. 결과는 원본 행 수, bronze·격리 행 수, 파티션별 확인된 행·파일 수다. 원본 0건은 두 출력 데이터셋의 파티션 목록이 모두 비어야 통과한다.
- `lake_io.staging_reader.list_staging_parquets`는 이름 전체 일치와 등록 데이터셋을 검사하고, run 내 해당 데이터셋의 실제 파티션 및 파일 수가 기대값과 정확히 일치하는지 본다. 경로 별칭, 특수 파일, 와일드카드, 비-Parquet 파일, 탐색 권한 오류나 중간 누락은 거부한다. 다른 run이나 이미 게시된 버전은 읽기 대상에 넣지 않는다. SQL 성공 후 파일을 다시 열거해 경로·장치·inode·크기·mtime·ctime 변화를 검사한다.
- Parquet마다 열 경로, 물리·논리 타입, definition 및 repetition level을 확인한다. 식별자 null이나 int32 번호, 순서가 바뀐 열, nullable 격리 목록 원소는 해당 검사에서 거부한다. SQL은 날짜 값과 날짜 파티션 일치, 격리의 run ID·stage·사유·원본 필드 수와 목록 원소도 검사한다.
- 명시적 DuckDB SQL은 실제 목록의 파일만 `read_parquet`에 전달하며 hive 추론을 끈다. 파일 목록, 파티션, run ID와 source ID는 매개변수로 바인딩한다. 파티션별 행 수와 합집합 전체 행 수, 원본 ID 일치, 고유 번호의 수·최소·최대, 고유 이벤트 ID 수를 집계한다. 번호가 int64이고 전체 행 수와 고유 번호 수가 N이며 최솟값 1·최댓값 N이면 1..N에 중복이나 공백이 없다. 이벤트 ID는 SQL에서 `sha256(source_file_id || ':' || CAST(source_record_no AS VARCHAR))`와 비교한다. Python은 파일 메타데이터와 그룹별 집계만 보유한다.
- 인메모리 DuckDB에 호출자가 정한 작업 메모리와 최대 spill 바이트를 전달한다. `max_spill_bytes=0`도 허용한다. run의 staging 아래 지정한 이름을 접두사로 쓰는 고유 임시 디렉터리를 만들고 종료 시 정리한다. 외부 확장 자동 설치·로딩은 껐다. 게이트는 이미 정상 종료된 입력 context의 검증을 대체하지 않으므로 호출자가 raw·압축 종료 이후 실행해야 한다.

## TDD와 실제 시험 출력

기존 가상환경의 DuckDB 2.0.0과 PyArrow 26.0.1을 사용했다. 다음은 행동별 구현 전후 실제 요약이다.

| 행동 | 구현 전 | 구현 후 |
| --- | --- | --- |
| 정확한 run·파티션 파일 열거 | `1 failed in 0.03s` | `1 passed in 0.02s` |
| DuckDB 실제 왕복 및 보호 메타데이터 보존 | `1 failed in 0.29s` | `1 passed in 0.15s` |
| 두 데이터셋 합집합의 번호·ID·원본 일치 | `6 failed, 5 passed in 0.45s` | `11 passed in 0.47s` |
| 물리 스키마와 행의 파티션 값 | `9 failed, 11 passed in 0.82s` | `20 passed in 0.68s` |
| 빈 run의 spill 경로 검증과 열거 오류 경계 | `1 failed, 40 passed in 0.82s` | `41 passed in 0.82s` |

픽스처는 표준 라이브러리 해시와 고정 SHA-256 벡터를 사용했다. SQL에서 별도로 재계산했으며 운영 식별자 함수는 시험에 가져오지 않았다. 정상 경로에서 보호 메타데이터와 입력 파일 바이트가 유지되고 게시 호출이 0회임을 확인했다. 빈 입력, 실제 null 식별자, 파일 누락·추가, 권한 및 검증 중 사라지는 파일도 시험했다.

```text
$ .venv/bin/python -m pytest -p no:cacheprovider tests/test_split_gate.py tests/test_staging_reader.py -q -rs
.............................................                            [100%]
45 passed in 0.83s

$ .venv/bin/python -m pytest -p no:cacheprovider tests/test_split_gate.py tests/test_staging_reader.py tests/test_staging_stats.py tests/test_staging_scan_errors.py tests/test_source_identity.py tests/test_dataset_policy.py tests/test_dataset_registry.py -q -rs
........................................................................ [ 31%]
........................................................................ [ 63%]
........................................................................ [ 95%]
...........                                                              [100%]
227 passed in 1.03s
```

두 최종 실행에서 건너뛴 시험은 0건이다. pytest 캐시와 바이트코드 생성을 비활성화했다.

## 변경 파일과 미검증 범위

- `src/ingest/split_gate.py`
- `src/lake_io/staging_reader.py`
- `tests/test_split_gate.py`
- `tests/test_staging_reader.py`
- `docs/stage1/split-gate-report.md`

이 함수는 검증 결과만 반환한다. 실제 원본, 초기 압축·CSV 게이트, 전체 호출자·게시 연결, 운영 규모에서의 작업 메모리 및 실제 spill 동작은 검증 범위 밖이다. 파일 목록 재확인은 호출자가 안정된 staging을 제공한다는 조건에서 변경을 검출하며, 외부 프로세스의 악의적인 경로 교체를 원자적으로 막는 잠금은 제공하지 않는다. 기존 파일과 검토 동결 산출물은 수정하지 않았고, Git 명령을 실행하지 않았다. 결과는 Dev 검산 및 Veri 검토 대상으로 남긴다.

## 부모 재검산 — 개발 측 이력

부모가 수정된 중간 파티션 분리 구현을 읽고, 원래 부모 통합시험 파일을 변경하지 않은 상태에서 신규·수정·통합 시험을 실행했다: `63 passed in 0.93s`. 별도 개발 중인 `tests/test_raw_intermediate_integration.py`만 제외한 주 회귀는 `578 passed in 19.62s`, skip 없음이었다. 이 회귀에는 Docker/PostgreSQL·비밀값 검사도 포함되지만 아직 미적용인 v12 후보의 승인이나 실제 원본 처리로 확대하지 않는다.

검토 범위는 이 기능의 기존 다섯 파일에 부모 소유 `tests/test_split_gate_integration_review.py`를 더한 여섯 파일이다. Python으로 여섯 파일의 EOF·줄 끝 공백을 검사했고 `git diff --check`도 통과했다. 이 결과는 독립 Veri 통과 전의 부모 검산이다.

## 같은 run의 중간·최종 staging 연결

부모의 통합시험은 실제 `stage_records → write_bronze_staging → validate_split_staging`을 같은 run으로 연결한다. 수정 전에는 `bronze_real/source_file_id=<현재 원본>`을 날짜별 최종 출력과 같은 목록으로 검사했다. 중간 디렉터리만 있는 헤더 전용 입력과 중간·최종 파일이 함께 있는 정상 한 행이 모두 파티션 목록 불일치로 실패했다.

- `list_staging_parquets(..., intermediate_source_file_id=<hex64>)`는 `bronze_real`에서만 이 옵션을 받는다. 입력은 소문자 SHA-256 hex 64자 전체에 일치해야 하며, 분리하는 경로는 같은 run의 `bronze_real/source_file_id=<정확히 그 ID>` 하나다. 게이트는 이미 검증한 source ID를 이 옵션으로 전달한다.
- 분리 전에 디렉터리 및 일반 파일 여부, 심볼릭 링크, 정확한 평면 순번 이름 `part-000000.parquet`부터의 목록을 확인한다. 디렉터리 탐색 중 권한 오류나 파일 없음은 전파한다. 중간 파일 내용은 읽거나 변경하지 않으며 DuckDB에 전달하지 않는다.
- 다른 원본의 중간 파티션, 알 수 없는 날짜, 최종 파일 수 불일치와 중간 경로의 규약 밖 파일은 계속 거부한다. 같은 run의 전체 staging 사용량 측정에는 중간 파일이 그대로 포함된다. 기존 중간 writer, 최종 writer 및 전체 staging 측정 구현은 수정하지 않았다.

부모 제공 기준 결과는 `2 failed, 45 passed in 0.87s`였다. 수정 전에 부모 시험 원본과 기존 신규 시험을 실행하여 다음 출력을 재현했다.

```text
$ .venv/bin/python -m pytest -p no:cacheprovider tests/test_split_gate.py tests/test_staging_reader.py tests/test_split_gate_integration_review.py -q --tb=short
FAILED tests/test_split_gate_integration_review.py::test_gate_accepts_same_run_intermediate_and_final_staging[header-only]
FAILED tests/test_split_gate_integration_review.py::test_gate_accepts_same_run_intermediate_and_final_staging[one-row]
2 failed, 45 passed in 0.85s
```

정확한 분리와 음성 사례를 추가한 구현 전 실행은 `14 failed, 47 passed in 0.97s`였다. 최종 실행에서는 부모 통합시험 파일을 수정하지 않고 같은 두 입력의 통과를 확인했다.

```text
$ .venv/bin/python -m pytest -p no:cacheprovider tests/test_split_gate.py tests/test_staging_reader.py tests/test_split_gate_integration_review.py -q -rs
...............................................................          [100%]
63 passed in 0.93s

$ .venv/bin/python -m pytest -p no:cacheprovider tests/test_split_gate.py tests/test_staging_reader.py tests/test_split_gate_integration_review.py tests/test_staging_stats.py tests/test_staging_scan_errors.py tests/test_source_identity.py tests/test_dataset_policy.py tests/test_dataset_registry.py -q -rs
........................................................................ [ 29%]
........................................................................ [ 58%]
........................................................................ [ 88%]
.............................                                            [100%]
245 passed in 1.14s
```

건너뛴 시험은 0건이다. 실제 raw·압축 종료에서 두 writer와 게이트를 거쳐 게시하는 파이프라인 및 운영 규모의 데이터는 미검증이다. 게이트는 중간 입력의 행 수나 내용 자체를 다시 검증하지 않는다. 변경은 위에 열거한 다섯 파일에 한정했고 Git 명령은 실행하지 않았다. 위 실행은 독립 검토 이전 개발 측 이력이다.

## Veri 독립 검토 — 1차 통과

검토 대상은 구현·시험·보고서 여섯 파일이며 `tests/test_split_gate_integration_review.py`를 포함한다. v13 계약과 구현·시험·보고서를 대조했고 범위 내 차단 지적은 없다. 정확한 최종 출력 목록, 현재 원본 중간 파티션 분리, 물리 스키마, bronze·격리 합집합의 번호·ID·행 합계, 탐색 오류 전파 및 SQL 이후 파일 변경 재확인을 검토했다.

Veri가 관련 회귀 8개 시험 파일을 직접 실행한 결과는 `245 passed in 1.08s`, skip 없음이었다. pytest 캐시와 바이트코드 생성을 끄고 profile scratch에 임시 데이터를 생성했다. `git diff --check`도 통과했다. 개발 측 `578 passed`를 Veri 독립 실행 결과로 간주하지 않는다.

승인은 안정된 staging과 정상 종료된 입력 context를 호출자가 제공한다는 전제의 게시 전 검증 함수에 한정한다. raw 종료 확인, 게시·활성화, 활성화 전 후보 보호, 실제 원본 처리, 실제 spill 및 대용량 자원 측정과 1단계 전체 완료는 포함하지 않는다.
