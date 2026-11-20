# v15 월분할 실행 연결

태스크 C 범위에서 월분할 API와 CLI를 연결했다. 게시 검증에는 합성 ZIP, ZIP64, gzip, Parquet, DuckDB 및 로컬 파일 저장소를 사용했다. 게시 잠금은 테스트 더블을 사용했다.

## 변경 경로

| 경로 | 변경 |
|---|---|
| `src/ingest/pipeline.py` | 기존 real 정책 및 data 경로 검사를 유지한다. 명시적 코드 버전으로 예약하고, `active_bronze_run`이 검증한 run ID 또는 `None`을 예약 직후 기준값으로 고정한다. 초기 예산 검사부터 입력, staging, 게이트, 게시까지 `running`과 `stage`로 감싼다. |
| `src/ingest/__main__.py` | `--code-version`을 필수로 받고 API에 전달한다. 게시 상태와 진단 종류를 유지하고, 분류되지 않은 키보드 중단은 일반 실행 오류로 기록하고 130을 반환한다. 연결 값, 예외 원문·체인·노트, 예약 토큰은 출력에서 제외한다. 한 번 호출한다. |
| `tests/test_monthly_pipeline.py` | 실제 배치 및 게이트 흐름, 부분 입력 거부, 단일 v15 예약, 기준값 변경 시 활성화 거부, 게시 실패 실행 재호출 거부를 확인한다. |
| `tests/test_ingest_cli.py` | 버전 필수 및 전달, 예약에 기록된 버전, 토큰과 연결 정보 비노출, 상태·진단·중단 종료 코드, 재시도 금지를 확인한다. |
| `tests/test_monthly_pipeline_postgres.py` | 기존 PostgreSQL 연동 케이스의 API·CLI 호출에 합성 코드 버전을 추가하고, CLI의 버전 기록과 토큰 비노출 단언을 추가했다. |
| `tests/test_v15_pipeline_claim_contract.py` | 기존 RED5, 예약·기준값·입력·쓰기 순서, 배리어 경합, 정책 및 data 경로, 예약 설치 후 동기화 실패, 실행 전 구간의 오류·중단으로 인한 권한 폐기를 확인한다. |
| `docs/stage1/v15-pipeline-execution-report.md` | 실행 기록과 검증 범위를 정리한다. |

정상 경로에서는 CSV를 끝까지 처리하고 압축 CRC와 raw 종료 해시 검사가 끝난 뒤 중간 Parquet를 읽는다. 분할 게이트가 스키마, 파티션별 집계, 논리 행 번호 및 ID 고유성을 검사하고, writer의 집계와도 일치한 뒤에만 `execution=execution`과 `split_gate_passed=True`를 넘긴다. 초기 및 배치 완료 시점의 월분할 검사에는 기존 `lake_io.run_budget.check_run_budget`을 사용한다. 입력·배치·spill 한도와 코드 버전은 호출자가 지정한다.

## §6.1a v15 시험 범위

| 시험 | 이번 검증과 남은 범위 |
|---|---|
| 11 | 순차 재사용을 거부했다. 실제 hard link 직전 배리어로 같은 run ID를 경쟁시켜 예약 성공 1건, 실패 1건, 실패 호출의 입력·staging 진입 0건을 확인했다. 경쟁 시험의 게시 경계는 의도적으로 실패시키는 더블이다. |
| 12 | 예약 파일이 없는 실행이 입력, staging, 게시에 진입하기 전에 거부되는 것을 월 진입점에서 확인했다. 예약 없는 호출의 manifest·활성화 직접 경계는 별도 게시·실행 컴포넌트 검증 범위다. |
| 13 | 실제 예약 설치 뒤 디렉터리 fsync 오류를 주입했다. 예약 존재 재조회, 동일 ID 재사용 거부, 입력 호출 0건을 확인했다. |
| 14 | 교체 전후 프로세스 강제 종료와 별도 프로세스 재시도 검증은 부모 검증에 남았다. |
| 14a | 실제 첫 파티션 이동 뒤 두 번째 게시에서 실패를 주입했다. 같은 실행을 실제 게시 함수에 다시 넘겨 거부됨을 확인했다. 포인터 교체 호출 0건, 이전 활성 run 유지, 잠금 더블 해제를 확인했다. 추가로 단계별 오류·중단 뒤 실행 가드의 쓰기·활성화 거부를 확인했다. |
| 15 | 월 진입점에서 CRC·CSV·헤더·해시·합계·ID 검증 실패 시 게시가 호출되지 않음을 확인했다. 활성화 조건 일곱 개의 개별 실패 주입과 분류 전체는 게시·실행 컴포넌트 및 통합 검증 범위다. |
| 16 | 실제 기존 활성 snapshot의 ID를 읽은 뒤 게이트 중 다른 합성 run을 활성화했다. 늦은 실행이 기준값 불일치로 중단되고 미활성화 확정으로 분류되며 새 활성 snapshot의 파일이 남는 것을 잠금 더블로 확인했다. 예약 직후 최초 조회 전에 활성화하는 시나리오와 실제 PostgreSQL·cleanup 경합은 이번 실행에 포함하지 않았다. |
| 17 | maintenance 및 fault_test 월 진입점이 data 디렉터리를 만들거나 입력을 읽기 전에 거부했다. |
| 18 | 월 진입점이 정식 `run_budget` 함수를 사용함과 초기·중간·최종 배치 검사 및 data 파일시스템 사용을 확인했다. |

## 명령과 결과

공통 명령 접두부 뒤에 각 실행의 인자를 붙였다. 각 실행에는 태스크 C 전용 basetemp를 사용했다.

```sh
TMPDIR=/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/v15-orchestration-integration PYTHONPATH=/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/v15-orchestration-integration/src PYTHONDONTWRITEBYTECODE=1 /home/skh/projects/ecommerce-log-data-platform-main-722c025/.venv/bin/python -m pytest -c pyproject.toml -p no:cacheprovider
```

| 실행 인자 | 결과 |
|---|---|
| `--basetemp=.pytest-c-baseline-6ca8 -q tests/test_v15_pipeline_claim_contract.py` | 종료 1. 5 failed. 최초 입력·staging 이전 예약 누락, 기존 예약 미반영, 실패 후 예약 누락, 동일 ID staging 재진입을 재현했다. |
| `--basetemp=.pytest-c-red-67d1 -q --tb=no tests/test_v15_pipeline_claim_contract.py tests/test_ingest_cli.py -k 'not fixture_activates_through_real_pipeline'` | 종료 2. fault_test 합성 batch ID에 잘못된 형식을 지정해 수집 오류 1건. 소문자 hex 64자로 고쳤다. |
| `--basetemp=.pytest-c-red-187b -q --tb=no tests/test_v15_pipeline_claim_contract.py tests/test_ingest_cli.py -k 'not fixture_activates_through_real_pipeline'` | 종료 1. 31 failed, 3 passed, 1 deselected. API·CLI 구현 전 필수 버전 및 예약·실행 경계 시험을 실행했다. |
| `--basetemp=.pytest-c-green-205e -q tests/test_v15_pipeline_claim_contract.py tests/test_ingest_cli.py -k 'not fixture_activates_through_real_pipeline'` | 종료 0. 34 passed, 1 deselected. 필요 시 실패 주입 게시 더블로 실제 게이트 경계를 확인했다. |
| `--basetemp=.pytest-c-integration-17a2 -q tests/test_monthly_pipeline.py tests/test_ingest_cli.py tests/test_v15_pipeline_claim_contract.py` | 종료 0. 60 passed. 공유 게시 API의 개발 중 구현과 처음 연동했다. |
| `--basetemp=.pytest-c-final-923d -q tests/test_monthly_pipeline.py tests/test_ingest_cli.py tests/test_v15_pipeline_claim_contract.py` | 종료 0. 63 passed. RED5 중 게시에 도달하는 두 케이스는 잠금 더블과 실제 게시 API를 사용해 통과했다. |
| `--basetemp=.pytest-c-collect-9e8a --collect-only -q tests/test_monthly_pipeline_postgres.py` | 종료 0. 5 collected. |
| `--basetemp=.pytest-c-regression-d71e -q tests/test_monthly_pipeline.py tests/test_ingest_cli.py tests/test_v15_pipeline_claim_contract.py tests/test_raw_reader.py tests/test_raw_archive_integration.py tests/test_raw_intermediate_integration.py tests/test_bronze_output.py tests/test_split_gate.py tests/test_split_gate_integration_review.py tests/test_run_budget.py` | 종료 0. 230 passed in 8.11s. |
| `--basetemp=.pytest-c-pg-collect-233e --collect-only -q tests/test_monthly_pipeline_postgres.py` | 종료 0. 5 collected. fixture 실행은 부모의 기존 PostgreSQL 검증 범위다. |

공유 게시 인터페이스는 별도 작업자의 워크스페이스 구현에 의존한다. 회귀 시험 시점의 구현에서는 전달된 실행에 대해 legacy 예약 파일을 만들지 않았고, 합성 입력은 실제 게시·활성화까지 성공했다. 게시 결과가 분류되어 돌아오면 CLI는 그 상태를 사용한다. 분류되지 않은 중단의 전후 포인터 판정은 공유 게시 및 프로세스 강제 종료 검증에 남았다. 실제 PostgreSQL 실행, 실데이터 및 운영 lake 사용, 상태 전환 승인, 저장은 이 작업에서 수행하지 않았다. 저장 전에는 부모의 독립 검증과 Veri 승인이 필요하다.
