# 1단계 월분할 호출자와 CLI 검증

기획 v14 §6.1, §6.1a, §13을 개발 사본의 합성 데이터로 검증했다. 보조 세션의 시험은 로컬 파일 저장소와 PyArrow·DuckDB를 사용하며 PostgreSQL 잠금 연결만 기존 `local_lock_doubles` fixture로 대체했다. 개발 착수 당시 A 후보의 최종 판정은 대기 중이었고 이후 부모가 Veri의 A14 명시 통과를 전달받았다. 이 선행 통과는 이번 C 호출자의 검토 통과를 뜻하지 않는다.

## API 실행 경계

1. **입력** — `ingest.pipeline.run_monthly_pipeline`은 real 정책 저장소의 data 경로를 준비하고 `check_run_budget`으로 실행 전 출력량과 data 파일시스템 가용량을 실측한다. `open_raw_container`가 호출자가 제공한 압축 컨테이너 전체 SHA-256을 검증한다. 이름의 확장자로 checked ZIP 또는 gzip 리더를 선택해 논리 CSV 레코드를 기존 중간 스키마로 기록한다. CSV, 압축, raw context가 이 순서로 모두 정상 종료돼야 중간 파일을 읽는다.
2. **검증** — `lake_io.staging_reader.list_staging_parquets`에서 같은 run, 같은 원본의 기대 파일 수와 일치하는 명시 목록을 받는다. 순번대로 파일을 열어 `iter_batches`로 원본 필드와 ID를 복원한다. 각 중간·최종 배치 완료 후 실제 `check_run_budget`을 호출해 그때까지 양수 출력이 기록된 파티션에 일반 파일이 최소 하나 있는지 확인한다. 기존 writer 한도 검사도 유지한다. 날짜·격리 writer 통계와 중간 행 수를 대조한 뒤 DuckDB가 파티션·전체 합계와 전역 ID를 확인한다. 월 밖 정상 UTC 날짜는 해당 날짜 파티션에 쓴다. 헤더만 있으면 출력이 없는 활성 스냅샷을 만들 수 있다.
3. **게시** — 입력 context와 출력·게이트 검증이 완료된 뒤에만 `BronzeChecks`의 검증값을 true로 채워 기존 `publish_bronze_run`에 넘긴다. 첫 게시 전, 각 게시 후, 활성화 직전의 검사와 전체 잠금·활성화 판정은 A API가 수행한다. 호출자는 고유 run ID로 단일 writer를 실행한다. 입력·게이트·게시 예외와 게시 진단은 API가 그대로 전파한다.

## CLI

`python -m ingest`에 `--lake-root`, `--raw-name`, `--expected-sha256`, `--run-id`, `--conninfo-env`, `--spill-dir-name`과 다음 한도를 모두 명시한다. 연결 정보는 지정된 환경 변수에서 읽는다.

| 옵션 | 단위 |
| --- | --- |
| `--batch-rows` | 행 |
| `--max-uncompressed-bytes` | 바이트 |
| `--memory-limit-bytes` | 바이트 |
| `--max-spill-bytes` | 바이트 |
| `--max-output-bytes` | 바이트 |
| `--min-free-bytes` | 바이트 |

- 활성화 확인은 종료 코드 0과 stdout JSON의 `confirmed`로 전달한다. 게시 진단이 있으면 stderr에 별도 경고를 기록한다.
- A가 제공한 `not_activated`와 `unknown`은 종료 코드 1과 stderr JSON으로 전달한다. `unknown`에는 A의 run ID, 원인과 진단의 예외 종류를 남긴다. 호출은 한 번이며 자동 재게시·새 run·롤백은 없다.
- A 판정 없이 전파된 예외는 상태 필드 없이 `execution_error`로 전달한다. CLI는 예외 본문·노트·트레이스백을 내보내지 않는다. 연결 환경 변수가 없거나 인자가 잘못된 경우 종료 코드 2를 사용한다.

## 실제 시험 결과

`TMPDIR=$PWD PYTHONPATH=$PWD/src PYTHONDONTWRITEBYTECODE=1`과 기존 `/home/skh/projects/ecommerce-log-data-platform/.venv/bin/python -m pytest`를 사용했다.

| 실행 | 실패 | 통과 | skip |
| --- | ---: | ---: | ---: |
| 월분할 왕복 RED, API 없음 | 3 | 0 | 0 |
| 월분할 첫 GREEN 시도, 테스트의 파일 수 기대값 오류 | 3 | 0 | 0 |
| 파일 수 기대값 정정 후 왕복 | 0 | 3 | 0 |
| 배치 체크포인트 RED, 실행 전 검사만 호출됨 | 1 | 0 | 0 |
| 체크포인트 연결 후 월분할 시험 | 0 | 4 | 0 |
| 입력·자원·게이트 실패 사례 추가 후 월분할 시험 | 0 | 23 | 0 |
| CLI RED, 진입점 없음 | 8 | 0 | 0 |
| CLI 연결 후 CLI 시험 | 0 | 8 | 0 |
| gzip 빈 입력과 CLI 인자 노출 방지 사례 추가 후 신규 시험 | 0 | 33 | 0 |
| 최종 배치 상한 RED, 기존 검사에서 먼저 실패 | 1 | 0 | 0 |
| 최종 신규 시험 2개 파일 | 0 | 34 | 0 |
| 최종 기존 오프라인 회귀 8개 파일 | 0 | 198 | 0 |

체크포인트와 최종 배치 상한의 단일 사례 RED 실행에서는 각각 3건, 24건을 선택하지 않았다. 오프라인 회귀는 중간·최종 writer, raw·중간 연결, split gate 및 연결, staging reader, run budget, 로컬 후보 보호를 대상으로 했다.

ZIP·gzip·ZIP64 정상 fixture에서 중복 내용의 별개 ID, 여러 줄 원문, 날짜·격리 값 및 실제 manifest 파일 해시를 활성 스냅샷으로 왕복 확인했다. ZIP·gzip의 헤더 전용 입력도 빈 스냅샷을 확인했다. 손상된 CRC, 헤더·CSV 구조·압축 한도·raw 해시·raw 종료 시 변경, 산출물 누락·초과, data 가용량 하한, 중간 행 수 불일치, DuckDB의 전역 ID·메모리 오류에서 새 게시 호출은 0회였고 이전 활성 스냅샷이 보존됐다. CLI에서는 합성 연결 값이 예외 체인·진단에서 출력되지 않는지, A 상태 전달과 경고의 종료 코드가 맞는지 확인했다.

보조 세션은 실제 월 원본의 다운로드·기록·실행·게시, 실 PostgreSQL 잠금 통합, 월 규모 자원 측정을 수행하지 않았다. 이후 부모가 보완한 PostgreSQL 시험은 아래 절에서 별도 구분한다.

## 변경 파일

- 신규 `src/ingest/pipeline.py`, `src/ingest/__main__.py`, `tests/test_monthly_pipeline.py`, `tests/test_ingest_cli.py`, `docs/stage1/monthly-pipeline-report.md`
- 배치 완료 hook `src/ingest/intermediate.py`, `src/ingest/bronze_output.py`

## 부모 검산과 v14 spill 경계 보완 — Veri 검토 전

부모가 구현과 신규 시험, 기존 writer와의 diff를 읽고 신규 시험 `34 passed in 4.00s`, 관련 열 시험 파일 `232 passed in 6.23s`를 직접 확인했다. 기존 PostgreSQL을 사용하는 부모 승인 fixture로 합성 ZIP·gzip·ZIP64, 빈 원본, 실제 CLI의 활성 스냅샷 생성과 연결 값 미출력을 추가 검증했다. `tests/test_monthly_pipeline_postgres.py`는 실제 DB 잠금을 대체하지 않으며 결과는 `5 passed in 1.59s`, skip 없음이었다. 환경 파일·자격 증명을 복사·출력하거나 서비스를 시작하지 않았다.

v14의 spill=data 파일시스템 조건을 점검하면서 기존 helper가 다른 장치 번호의 run 루트·생성된 spill을 거부하지 않는 모의 반례 두 건을 발견했다. 수정 전 `2 failed in 0.05s`를 확인한 뒤 `staging_spill_directory`에서 data와 run 및 생성된 spill의 `st_dev`를 비교하도록 보완했다. 같은 동작을 사용하는 게이트의 기존 파일 목록·SQL·스키마 규칙은 변경하지 않았다. 장치 차이는 모의 값이며 실제 마운트 실증은 아니다. 보완 후 기존 범위와 새 장치 시험은 `234 passed in 6.28s`, skip 없음이었다.

최종 C 검토 요청 범위는 기존 일곱 파일과 부모의 `tests/test_monthly_pipeline_postgres.py`, `src/lake_io/staging_reader.py`의 spill 장치 guard, `tests/test_staging_spill_device.py`를 합한 열 파일이다. 제품 실원본 처리·월 규모 자원 한도 확정·1단계 전체 게이트는 아직 미완료다.

## 고정 사본 최종 부모 실행

D의 진행 중인 프로파일링 코드가 들어가지 않도록 `/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/monthly-pipeline-review-v14`에 승인 의존성과 C 열 파일만 고정했다. A/B 17파일의 기존 고정 해시가 변하지 않았음을 확인했고, C 열 파일의 EOF·줄 끝 공백과 복사 바이트 동일성도 검증했다. 소유 파일과 해시는 부모 scratch의 `monthly-pipeline-review-hashes.json`에 기록했다.

이 사본에서 `--ignore=tests/test_secret_scan.py` 전체 회귀 결과는 `687 passed, 46 skipped in 16.73s`였다. skip은 기존 A PG31, 신규 C PG5, 기존 Docker10이다. 이어 부모 승인 fixture로 **이 고정 사본의 C PG5를 다시 실행해 `5 passed in 1.55s`, skip 없음을 확인**했다. A PG31은 선행 후보 검토에서 독립 통과한 범위이며 이번에 다시 실행한 것으로 보고하지 않는다. secret scan·기존 Docker 후보 재실행, 실제 별도 마운트, 월 전체 실원본 및 성능은 이 고정 실행 범위 밖이다.

PostgreSQL 재현은 주 프로젝트에서 `env TMPDIR=<부모scratch> PYTHONPATH=<고정사본>/src PYTHONDONTWRITEBYTECODE=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python <부모scratch>/check_candidate_v14_pg.py <고정사본> tests/test_monthly_pipeline_postgres.py`다. 사용자 환경 파일을 복사하거나 값을 출력하지 않는다. C는 현재 Veri 검토 전이다.

## R2 — 중간 파일 순번 자릿수 경계 수정, 재검토 대기

Veri는 첫 사본의 회귀와 실제 PG5를 독립 통과시켰으나 `part-999999.parquet`와 `part-1000000.parquet`의 경계에서 사전순 정렬이 레코드 순서를 뒤집는 문제를 발견했다. `:06d`는 최소 폭이므로 더 긴 파일 순번이 같은 폭을 유지하지 않는 것이 원인이다. 부모가 실제 두 Parquet 파일을 사용해 같은 폭 및 6→7·7→8자리 경계를 양방향 열거하고 파일 내 여러 행과 batch=1을 검사했다. 수정 전 `4 failed, 2 passed in 0.17s`로 재현했다.

`pipeline._read_intermediate`의 정렬 키만 파일명 순번을 읽은 정수로 바꿨다. writer 파일명·스키마·배치 상한·원본 ID 생성 규칙을 바꾸지 않았다. 회귀 파일 `tests/test_intermediate_file_order.py`를 추가해 C 요청 범위는 열한 파일이다. 관련 회귀는 `240 passed in 6.35s`였다. 실제 백만 파일 생성이나 운영 규모 처리를 검증한 것은 아니다.

첫 사본은 그대로 두고 `/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/monthly-pipeline-review-r2-v14`에 수정본을 고정했다. 이 R2 사본의 전체 회귀는 `693 passed, 46 skipped in 16.27s`(secret scan 제외), 실제 기존 PostgreSQL C 시험은 `5 passed in 1.58s`, skip 없음이었다. 전체 회귀 skip의 구성과 미검증 범위는 위와 같다. Veri의 교차 검토 및 명시적 재검토 통과 전이며 Git 저장·실원본 실행을 하지 않았다.
