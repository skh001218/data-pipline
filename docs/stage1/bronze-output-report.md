# v13 bronze·격리 Parquet staging 출력

기획서 6.1a의 v13 물리 스키마를 적용했다. 몇 가지 날짜와 잘못된 데이터 행을 만든 임시 픽스처로 검사했다.

## API와 동작

- `ingest.bronze_output.write_bronze_staging(backend, run_id, source_file_id, records, *, batch_rows, max_output_bytes, min_free_bytes)`는 입력·bronze·격리 행 수와 `(dataset, partition)`별 이번 호출의 행·파일 수를 반환한다. 빈 입력은 0건을 반환한다.
- 빈 입력까지 원본 ID 형식을 확인한다. 각 레코드의 원본 ID, 1부터 이어지는 번호, 승인된 함수로 계산한 이벤트 ID, 문자열 목록을 검증하고 승인된 분류 함수를 호출한다.
- 분류 결과를 단일 배치 안에서 모은다. 그룹당 파일 하나를 쓰고 배치 전체를 비우므로 날짜별 배치나 열린 writer를 유지하지 않는다. 파티션별 누적 행·파일 통계만 남긴다. 파일명은 파티션 안에서 `part-000000.parquet`부터 시작하며 `xb`로 연다. 기존 파일과 실패 시 남은 staging 파일 및 디렉터리는 진단용으로 보존한다.
- Arrow 테이블의 이름·순서·타입·nullability·메타데이터가 고정 스키마와 정확히 같은지 파일을 만들기 전에 검사한다. 원본 아홉 문자열과 격리의 모든 원본 필드는 공백, 빈 문자열, 따옴표와 줄바꿈을 유지한다. `event_date`는 date32이고 파티션 일자를 사용한다. 격리는 필드 개수와 지정된 판정 사유 및 실행 식별자를 보존한다.
- `lake_io.staging_stats.measure_run_staging(backend, run_id)`은 `data/_staging/<run_id>`에서 중간 산출물을 포함한 모든 일반 파일을 합산한다. 기존 경로 검증과 엄격한 scanner를 사용하고, 탐색 도중 권한 오류나 사라진 항목이 있으면 실패한다. 경로가 아직 없을 때만 가장 가까운 기존 디렉터리의 가용량을 읽고 0바이트를 반환한다. 시작·파일 쓰기 직전·직후·최종 반환 전에 같은 run의 staging을 검사한다. 이미 게시되어 이동한 파일은 이 측정에 포함되지 않는다.
- 입력 context의 정상 종료와 게시 전 전체 CRC·CSV·전역 ID·합계 및 게시 연동은 호출자의 책임이다. 이번 writer의 성공은 전체 게시 게이트의 성공을 뜻하지 않는다.

## TDD 실제 출력

기존 가상환경의 PyArrow 26.0.1과 pytest 9.2.0을 사용했다. pytest 캐시와 바이트코드 생성을 비활성화했다. 행동을 추가할 때마다 표적 시험을 먼저 실행한 뒤 구현했다. 아래는 각 실행의 요약 출력이다.

| 행동 | 구현 전 | 구현 후 |
| --- | --- | --- |
| 동일 run의 디렉터리 합산 | `1 failed in 0.03s` | `1 passed in 0.02s` |
| 여러 날짜와 배치 쓰기 | `1 failed in 0.07s` | `1 passed in 0.06s` |
| 격리 값과 사유 우선순위 | `1 failed, 1 passed in 0.08s` | `2 passed in 0.07s` |
| 레코드와 batch 인자 검증 | `11 failed, 2 passed in 0.16s` | `13 passed in 0.10s` |
| 누적 바이트와 가용량 검사 | `7 failed, 13 passed in 0.16s` | `20 passed in 0.14s` |
| 쓰기 전 Arrow 스키마 불일치 거부 | `3 failed, 20 passed in 0.23s` | `23 passed in 0.20s` |
| run 이름과 엄격 탐색 경계 | `1 failed, 10 passed in 0.06s` | `11 passed in 0.05s` |

물리 스키마 시험은 Parquet 열의 물리·논리 타입과 definition/repetition level을 직접 검사했다. 별도의 값 시험은 실제 디코딩한 목록과 원소, 나머지 열에 null이 없는지 검사했다. 날짜 경계 0001년·9999년과 월 경계, 빈 입력, 파일 덮어쓰기 방지, 입력 예외 시 이전 배치 보존도 검증했다.

```text
$ .venv/bin/python -m pytest -p no:cacheprovider tests/test_bronze_output.py tests/test_run_staging_stats.py -q -rs
........................................                                 [100%]
40 passed in 0.28s

$ .venv/bin/python -m pytest -p no:cacheprovider tests/test_bronze_output.py tests/test_run_staging_stats.py tests/test_staging_stats.py tests/test_staging_scan_errors.py tests/test_bronze_classification.py tests/test_resource_budget.py tests/test_csv_records.py tests/test_source_identity.py -q -rs
........................................................................ [ 41%]
........................................................................ [ 83%]
.............................                                            [100%]
173 passed in 0.50s
```

두 최종 실행에서 건너뛴 시험은 0건이다.

## 변경 파일과 미검증 범위

- `src/ingest/bronze_output.py`
- `src/lake_io/staging_stats.py`
- `tests/test_bronze_output.py`
- `tests/test_run_staging_stats.py`
- `docs/stage1/bronze-output-report.md`

기존 파티션 측정 API의 실행 코드는 수정하지 않았다. 실원본, 게시 및 활성화 연결, 다른 세션의 중간 통합 시험, 대용량 성능과 전체 저장소 시험은 이번 검증 범위 밖이다. 초기 기준선 확인에서 Git 금지 지시를 놓쳐 읽기 전용 Git 명령을 사용했다. Git 상태를 변경하는 작업은 수행하지 않았다.

## 부모 세션 검산 (작성자 기록)

부모가 구현·두 시험 파일·보고서를 읽고 신규 40개 시험을 직접 실행해 `40 passed in 0.28s`를 확인했다. 별도 세션이 개발 중인 `tests/test_raw_intermediate_integration.py`만 명시적으로 제외한 주 회귀는 `515 passed in 18.92s`, skip 없음이었다. 이 실행에는 기존 Docker/PostgreSQL·비밀값 검사 회귀가 포함됐지만 아직 미적용인 v12 스냅샷 후보나 실제 원본 처리까지 검증한 것은 아니다.

Python AST 비교로 기존 `measure_staging` 함수의 실행 코드가 HEAD와 동일함을 확인했다. 신규 네 파일의 EOF·줄 끝 공백과 `git diff --check`도 통과했다. 전체 run staging 측정은 게시로 이동한 버전까지 포함하는 전체 게시 예산과 구분한다.

## Veri 최종 확인 — 기능 1차 통과와 전달 차단 구분

날짜·격리 staging writer와 동일 run staging 측정 5파일은 Veri 검토에서 명시적 통과했다. 신규 두 시험과 관련 회귀를 포함한 8개 시험 파일을 독립 실행해 173개가 통과했고 skip은 없었다. 승인된 별도 clone과 AST를 비교해 기존 `measure_staging` 함수의 실행 코드가 같음을 확인했다. 설명 주석·docstring은 한글이며 코드와 일치한다. 위 부모 전체 515개 및 개발 중 `test_raw_intermediate_integration.py` 제외 기록은 작성자 결과이며 이번 독립 실행으로 대체하지 않는다.

최초 원격 main `e8a652740ac1b37379bf529173875355ebfd1b4e`에서 시작한 별도 clone에 승인된 5파일만 복사한 뒤, PyArrow가 설치된 기존 검증 인터프리터로 관련 173개를 다시 실행해 통과했다. 당시 이 원격 기반의 pyproject/lock에는 PyArrow가 없었다. `uv sync --frozen --offline`으로 만든 깨끗한 환경은 새 시험 수집 시 `ModuleNotFoundError: No module named 'pyarrow'`로 실패했다. 의존성은 별도 intermediate 범위라 이번 5파일에 임의 포함하지 않고 Draft PR #2의 병합을 차단했다.

이후 승인된 intermediate·의존성 5파일만 별도 PR #3으로 전달·병합했다. 그 squash main `bc1ad88faf40679c9149240af6cbbd51a6bdead3`를 PR #2의 별도 작업 clone에 일반 merge로 반영했다. 기존 검증 환경이 아닌 비어 있던 새 환경을 `uv sync --frozen --offline`으로 생성해 실제 모듈 경로와 Python 3.13.18 / PyArrow 26.0.1 / DuckDB 2.0.0을 확인했다. 새 환경으로 이 정확한 스냅샷의 전체 515개 시험이 통과했고 skip은 없었다(19.21초). Docker/PostgreSQL·비밀값 검사 회귀를 포함하며 미검토 gate·raw_intermediate 개발 파일은 포함하지 않았다. lock 검사도 성공했다. 이 결과로 기존 설치 차단은 해소됐으며, 의존성 파일은 이미 병합된 기반이므로 PR #2의 변경 집합은 승인된 날짜·격리 출력 5파일만 유지한다.

실원본·대용량 성능·CRC/raw context 종료·전역 ID·publish/activate 연결과 게시로 옮겨진 버전까지 포함한 전체 예산·1단계 전체 게이트는 미검증이다. 공유 작업트리는 reset/stash/checkout하거나 다른 개발 파일을 변경하지 않았다.
