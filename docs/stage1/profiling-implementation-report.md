# 1단계 프로파일링 fixture 구현 보고

승인된 A14·C R2 및 v15 설계가 포함된 기준선 `bd0a74cff80ae51209cc1f41f1810f73ec7e04b5`에서 D의 분할 게시본 조회를 재검증했다. 기획서 v15의 4.4, 6.1a, 6.2, 10.2, 10.3, 13절을 참조했다. D는 Veri 검토 대기 중이며 실제 월간 실행은 미실시다.

## 조회 계약

`ingest.profiling.profile_bronze_snapshot`은 `backend`, 단일 `source_file_id`, 키워드 인자인 `expected_month`(YYYY-MM), `workspace_run_id`, `memory_limit_bytes`, `max_spill_bytes`를 받는다. 반환값은 JSON으로 직렬화할 수 있는 dict다. 출력 경로와 저장은 호출자 소유다.

- `reading_bronze_snapshot`에서 활성 run의 정확한 버전과 파일을 pin하고 파일 크기 및 SHA-256 검증을 적용한다. DuckDB에 `snapshot.files`의 명시 경로만 넘기고 와일드카드와 Hive 추론을 차단한다.
- SQL에서 실제 파일별 수를 센 뒤 파티션별 선언, bronze·격리 각각의 합계, 원본 레코드 수와 대조한다. 원본 ID, 격리 run ID, bronze의 물리 `event_date`와 파티션 날짜도 점검한다. 불일치는 예외로 전달하고 보고값 생성을 중단한다.
- `expected_month` 밖의 bronze 행은 정상 날짜 분포 및 전체 집계에 그대로 포함한다. `outside_expected_month`에서 그 행 수와 각 dataset, partition, version, 파일 경로 및 파일별 행 수를 제공한다. 격리는 사유별 그룹 건수만 제공한다.
- `lake_io`의 staging 정책과 데이터 경로 검사를 거친 뒤 `data/_staging/<workspace_run_id>`를 전용으로 확보한다. 상위 staging과 data의 장치가 다르면 DuckDB를 열기 전에 실패한다. `staging_spill_directory`가 만드는 작업별 임시 디렉터리에서만 DuckDB spill을 허용한다. 연결을 닫고 작업별 디렉터리를 정리한 뒤 pin 토큰을 해제한다. 사용 중인 작업 경로는 거부한다.
- DuckDB에 명시한 바이트 한도를 적용한다. 쿼리 실행은 단일 스레드를 사용한다. DuckDB 메모리 설정은 프로세스 전체 RSS 상한과 별개이며 반환된 집계의 Python 메모리도 별개다. 집계 중 자원이 부족하면 오류를 전파한다.

## 집계와 분석 반영 사항

| 집계 | 관측 정의 및 해석 |
| --- | --- |
| 날짜와 이벤트 유형 | 실제 bronze UTC 날짜별 건수와 원본 event_type별 월 내 건수·비율. 분모는 해당 UTC 월의 bronze 전체다. 날짜와 유형은 관측된 그룹을 출력한다. 실제 월별 허용값과 날짜 완전성은 실측 전이다 |
| 원본 열 결측 | 9개 열별로 빈 문자열, 공백만 있는 문자열, SQL NULL, 관측값을 센다. 공백은 ASCII 공백류, Unicode 구분 문자, NEL 및 일부 공백 제어 문자를 포함한다. 비교 및 비결측 그룹에는 원본 문자열을 그대로 사용한다. 승인 writer의 bronze 스키마는 NULL을 허용하지 않는다 |
| 쏠림 | category_id, category_code, brand별 관측 원문 값과 결측 상태의 건수·전체 bronze 대비 비율. 사용자·세션·상품 ID별 원문은 보고서에 싣지 않는다 |
| 세션 키 근거 | 결측 raw session ID 행, 결측 user ID 행, 둘 중 하나라도 결측인 행을 각각 센다. 비결측 raw ID에 대해 알려진 사용자 수별 ID 분포, 여러 사용자에게 나온 ID 수와 해당 행 수, 사용자 결측이 있는 ID 수, 알려진 사용자가 없는 ID 수를 제공한다. 한 원본에서 충돌이 없더라도 전체 구간의 고유성은 판단 보류다 |
| 관측 세션 | 두 원본 ID가 모두 있는 `(user_id, user_session)` 조합을 fixture 집계 키로 사용한다. 조합별 이벤트 수, UTC 최초·최후 시각 차(초), 연속 관측 UTC 날짜 사이에 완전히 비어 있는 날짜 수 중 최대값을 분포로 제공한다. 단일 날짜의 최대 공백은 0이다. 불일치·해석 실패 시각 행을 별도 집계하고 그 행이 속한 세션을 지속시간 분모에서 제외한다. 이 분포로 `final` 여부는 판정할 수 없다 |
| 다중 purchase | 관측 조합에서 purchase가 두 건 이상인 세션을 대상으로 purchase 수, 알려진 상품·시각의 다양성, 동일 상품 반복 및 상품·시각 동시 반복, 구매 상품·시각 결측, view·cart·remove_from_cart 건수를 분포로 제공한다. 주문 수와 판매 수량 해석은 검토 전이다 |
| cart·view 없는 purchase | §10.3 품질 진단의 집계 단위는 purchase 이벤트 행이다. 모든 purchase와 조합 키 결측 purchase를 먼저 센다. 조합 키가 있는 purchase에서는 동일 세션 내 해당 이벤트가 관측되지 않은 건수 및 비율을 제공한다. 별도로 유효 시각과 상품이 있는 purchase에서만 동일 상품의 엄격히 이른 cart·view 관측 여부를 계산한다. 그 분모에 들어가지 못한 건수도 보고한다. 관측 범위 밖의 이력과 필수값이 빠진 비교 이벤트의 관계는 알 수 없다. `final`의 조회 없는 구매 세션 비율은 지표 정의서 초안에서 세션 그레인으로 정의한다 |
| 상품 속성 | 상품별 brand와 category_id의 비결측 고유값 수, 결측 행 수, 동시각 비결측 값 충돌, 동시각 결측·비결측 혼재, 인접 시각의 값 변화와 양방향 결측 전환을 계산해 분포로 요약한다. 동시각 순서를 만들지 않고 충돌·혼재가 걸친 인접 시각 쌍은 별도 계수한다. 상품 ID 또는 시각 부족도 건수로 제공한다. 관측된 변화의 업무 의미와 유효 기간은 미정이다 |
| 내용 동일 그룹 | 원본 9열이 모두 동일한 그룹 수, 해당 그룹 소속 행 수와 비율, 각 그룹의 첫 한 행을 제외한 초과 행 수와 비율을 보고한다. 분모는 전체 bronze이고 읽은 행은 모두 집계에 남는다 |
| 가격과 사용자 활동량 | 비결측 price에 DuckDB `TRY_CAST(... AS DOUBLE)`을 적용한 뒤 유한값만 통계에 쓰고, 해석 실패·비유한값과 수치 0을 계수한다. 가격 문자열은 보존하며 결과는 단위 미상 관측 가격의 수치 근사다. 사용자별 이벤트 수는 비결측 user ID를 대상으로 분포만 제공하고 사용자 결측 행을 별도 계수한다 |

모든 분포는 관측 수, 최소, 제1사분위, 중앙, 제3사분위, 최대를 반환한다. 분위수는 DuckDB `quantile_disc`로 산출한다. 관측치가 없는 분위수와 분모가 0인 비율은 JSON `null`이다. Python으로 전달하는 값은 파일 메타데이터와 그룹 집계·분포만이다. 범주값의 고유수가 많으면 범주별 결과 크기도 늘어난다.

## 합성 검증

- 합성 레코드는 승인 writer로 Parquet를 쓰고, 기존 `local_lock_doubles`를 끼운 A 게시 API로 fixture에만 게시했다. 조회는 실제 `reading_bronze_snapshot`과 DuckDB를 사용했다.
- 이전 D 구현 보고에 기록된 RED는 모듈·집계·중복 비율 누락과 staging 장치 차단 누락을 확인한 것이다. 이번 기준선에서는 기존 12개 시험이 첫 실행부터 통과했다. 해당 실행은 기존 동작의 재현이며 이번 변경의 RED 증거는 없다. 이번 수정 범위는 보고서와 지표 초안이다.
- 활성 run 교체 뒤 이전 같은 날짜 버전과 소멸 날짜를 제외했고, DuckDB에 전달된 파일 경로와 Hive 추론 비활성화를 확인했다. 월 밖 파일 위치, 빈 원본, 격리 전용 원본, 공백·중복·세션 충돌·구매 구조·상품 속성을 검산했다.
- 실제 bronze 또는 격리 건수의 불일치, 실제 DuckDB 메모리 오류와 spill 0 설정, staging 장치 차이 주입, 사용 중인 작업 경로를 검증했다. 성공·실패 후 fixture Parquet와 메타데이터의 바이트를 비교하고 pin 토큰의 해제를 확인했다. 조회 중 게시 및 디렉터리 glob은 실패하도록 감시했다.

워크스페이스 루트에서 실행한 명령이다.

```bash
export TMPDIR=/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/v15-claims-profile-dev
export PYTHONPATH=/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/v15-claims-profile-dev/src
export PYTHONDONTWRITEBYTECODE=1
/home/skh/projects/ecommerce-log-data-platform-main-722c025/.venv/bin/python -m pytest -c pyproject.toml -p no:cacheprovider -q \
  --basetemp .pytest-task-b-inherited-yc4m tests/test_profiling.py
/home/skh/projects/ecommerce-log-data-platform-main-722c025/.venv/bin/python -m pytest -c pyproject.toml -p no:cacheprovider -q \
  --basetemp .pytest-task-b-regressions-b7xq \
  --ignore=tests/test_stage0_docker.py \
  --ignore=tests/test_bronze_runs_postgres.py \
  --ignore=tests/test_monthly_pipeline_postgres.py \
  --ignore=tests/test_secret_scan.py
```

- D fixture **12 passed in 2.39s**. 로컬 회귀 **704 passed in 18.97s**이며 D fixture 12개를 포함한다.
- Docker·실제 PostgreSQL 시험 파일 3개와 Git을 실행하는 비밀값 검사 시험 파일을 위 명령에서 제외했다. fixture 디렉터리는 실행별로 분리했다.

## 미정과 검증 범위

- 실제 2019년 10월 원본 프로파일과 월간 실행 `[미실시]`. 모든 실측값은 `[실측 전]`이다. 날짜별 완전성, 관측 종료, 날짜 소유 규칙, K·장기 세션 임계, 최소 표본, 가격대·사분면·RFM 경계, 허용 지연과 운영 메모리·spill 값은 `[미정]`.
- 동시각 속성 충돌과 결측 전환의 업무 의미, 다중 purchase의 주문 가정, 가격 단위·통화, 필수값 결측 및 동시각 구매 이벤트의 분석 정책은 실측 및 협의 항목이다.
- 이 시험의 잠금은 대역이고 장치 불일치는 주입이다. 실제 PostgreSQL 경합, 별도 마운트, 실제 데이터 성능·spill 처리량 및 허용 범위는 이 fixture에서 검증하지 않았다. 지표 정의는 [v1 초안](metrics-definition-v1-draft.md)이며, silver·마트 구현과 파이프라인 연동은 별도 작업이다.

## D 담당 파일

- [프로파일 조회](../../src/ingest/profiling.py) 및 [합성 fixture 시험](../../tests/test_profiling.py) — 기존 구현 재검증
- [구현 보고](profiling-implementation-report.md) 및 [지표 정의서 v1 초안](metrics-definition-v1-draft.md) — 이번 수정
