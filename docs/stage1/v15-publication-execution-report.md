# v15 브론즈 게시 실행 자격 연결

## 변경 파일

- `src/lake_io/bronze_runs.py`
- `tests/test_v15_publication_execution.py`
- `docs/stage1/v15-publication-execution-report.md`

## 구현

`publish_bronze_run`은 선택 키워드 인자 `execution=None`과 `split_gate_passed=False`를 받는다. 예약 실행을 받은 경로는 실행과 요청의 run ID 및 원본 ID를 대조한다. 제출된 실행의 `publish`로 전체 게시와 각 파티션 게시, 불변 manifest 기록을 감싼다. 이 경로의 예약은 이미 설치된 `_claims` 하나다. 기존 내부 호출은 `execution=None`으로 v14의 `_bronze_run_ids` 예약과 게시 경로를 사용한다. 두 경로 모두 기존 manifest를 거부한다.

전역 잠금 아래 날짜 소유권을 검사한 뒤 모든 대상 파티션 잠금을 사전순으로 확보한다. 기존 경계마다 `lake_io.run_budget`으로 검사하고 기존 로컬 게시 API로 같은 파일시스템에서 이동한다. 예약 실행은 교체 전에 불변 manifest를 재조회해 구성한 `BronzeRun`과 일치하는지 확인한다. 검증된 입력 플래그, 호출자가 넘긴 분할 게이트, 전체 게시 완료, manifest 재조회 일치, 현재 잠금 및 자원 검사 결과를 `attempt_activation`에 연결한다. 자원 검사 콜백은 측정 뒤에도 모든 잠금을 재확인한다. PID, claim, 활성 포인터 기준값 검증은 승인된 실행 객체에 맡긴다.

교체 전 오류는 게시 미활성화 확정으로 분류한다. 교체 시도 뒤 성공 응답이나 재조회로 교체를 확인하면 활성화 확인을 유지한다. 교체를 확인할 수 없으면 판정 불명과 재조회 진단을 남긴다. 알려진 manifest 정리 오류는 교체 전에 중단한다. 활성화 확인 뒤 정리 진단이 있으면 활성 포인터를 유지하면서 실행 권한을 폐기한다.

## 로컬 시험

실제 임시 파일 저장소와 기존 `local_lock_doubles`를 사용했다. 정상 2개 파티션과 빈 게시, 단일 예약, 입력 플래그 및 행 수, 분할 게이트 생략, claim 상실, 파티션 일부 게시 실패, manifest 누락·불일치·조회 오류, 설치 뒤 manifest fsync 오류, 잠금 상실 및 자원 검사 도중 잠금 상실, 마지막 출력량 초과, 활성 기준값 불변·변경·첫 조회 전 활성화, 중단 실행의 재사용 거부, 교체 결과 3분류와 정리 진단을 검증했다.

다음 명령의 공통 실행부는 지정된 환경, Python, pytest 설정을 재현한다. 각 실행에 A 소유의 서로 다른 `--basetemp`를 사용했다.

```bash
pytest_a() {
  TMPDIR=/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/v15-orchestration-integration \
  PYTHONPATH=/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/v15-orchestration-integration/src \
  PYTHONDONTWRITEBYTECODE=1 \
  /home/skh/projects/ecommerce-log-data-platform-main-722c025/.venv/bin/python \
    -m pytest -c pyproject.toml -p no:cacheprovider "$@"
}

pytest_a --basetemp=.pytest-v15-a-red-01 tests/test_v15_publication_execution.py --tb=no
pytest_a --basetemp=.pytest-v15-a-red-check-02 tests/test_v15_publication_execution.py -x --tb=short
pytest_a --basetemp=.pytest-v15-a-green-03 tests/test_v15_publication_execution.py tests/test_candidate_protection.py tests/test_bronze_runs.py tests/test_run_metadata.py
pytest_a --basetemp=.pytest-v15-a-green-04 tests/test_v15_publication_execution.py tests/test_candidate_protection.py tests/test_bronze_runs.py tests/test_run_metadata.py tests/test_run_budget.py tests/test_run_claims.py tests/test_run_execution.py
pytest_a --basetemp=.pytest-v15-a-final-05 tests/test_v15_publication_execution.py tests/test_candidate_protection.py tests/test_bronze_runs.py tests/test_run_metadata.py tests/test_run_budget.py tests/test_run_claims.py tests/test_run_execution.py
```

| 실행 | 결과 |
| --- | --- |
| `red-01` | 31 실패 |
| `red-check-02` | 첫 실패에서 종료. 기존 API의 `execution` 인자 부재로 인한 `TypeError` 확인 |
| `green-03` | 126 통과, 1 실패. 주입값 0이 출력량 초과에 앞서 인자 범위 검증에 걸려 시험이 기대한 경로와 달랐다. 허용 범위의 7바이트를 주입해 8바이트 산출물의 초과 경로를 검사했다. |
| `green-04` | 238 통과 |
| `final-05` | 239 통과, A 신규 시험 33건 포함 |

## 통합 경계

월분할 C 호출부의 임시 인터페이스 의존성이 남아 있다. C는 첫 staging 쓰기 전 예약한 진행 중인 `RunExecution`을 전달하고 실제 split gate 통과 뒤 `split_gate_passed=True`를 전달해야 한다. 이 묶음은 그 호출부와의 통합 시험을 포함하지 않는다.

실제 PostgreSQL 잠금과 cleanup 경합, 게시 프로세스 강제 종료 및 재조회, 실제 데이터와 운영 자원값 검증은 상위 담당자에게 남아 있다. 실제 데이터 게시는 수행하지 않았다. 저장 전 상위 담당자의 독립 검증과 Veri 승인이 필요하다.

## 부모 검산 — 알려진 게이트 거부의 게시 선행 차단

부모가 코드·시험·보고서를 읽고 초기 관련 회귀 `239 passed in 10.49s`를 확인했다. C 변경을 제외한 첫 고정본에서는 frozen/offline 새 가상환경 회귀 `872 passed in 28.32s`였다(PG 2파일·Docker·secret pytest 제외). 그러나 추가한 `test_false_split_gate_prevents_any_publication`은 `1 failed in 0.16s`로 분할 게이트가 거짓인데 두 파티션이 이미 이동한 뒤 활성화만 거부되는 반례를 재현했다. 기존 시험의 교체 0건만으로 게시 0건을 입증할 수 없었다.

부모는 예약 실행 경로의 이미 알려진 `split_gate_passed is not True`를 첫 파티션 이동 전에 거부하도록 보완했다. 기존 v14 내부 경로와 실행 컴포넌트는 변경하지 않았다. 회귀는 실제 moves 빈 목록, 미활성화 확정, aborted 및 run manifest 부재를 검사한다. 보완 후 관련 시험은 `240 passed in 10.47s`, skip·경고 없음이었다. 신규 게시 시험은 34건이다. 이전 고정본은 수정하지 않고 보존하며, 재검토는 `v15-publication-execution-review-r2`의 정확한 세 파일로 요청한다. 이는 부모의 추가 수정이며 아직 Veri 승인 전이다.

## M1 데이터 루트 자격

예약 실행을 받은 게시 API는 대상 backend를 잠금, 자원 측정, 게시 메타데이터 접근 전에 `require_backend(backend)`에 전달한다. 파티션 이동과 불변 manifest 기록의 각 쓰기 콜백 전후, 자원 측정 전후, manifest 조회와 활성화 잠금 검증 뒤에도 대상 자격을 확인한다. 활성 기준값 콜백을 마친 후 `_Activation.replace` 호출 바로 앞에서 다시 확인한다. 각 자격 검사에서 발생한 `RunExecutionError`는 원래 예외 객체를 호출자에게 전달하며, 확보한 잠금은 정리한다. 기존 `execution=None` 호출은 종전 예약 및 게시 흐름을 사용한다.

다른 루트에 같은 run·원본의 예약이 있더라도 대상에 대한 자격이 생기지 않는다. 교차 루트 회귀는 두 lake의 기존 활성 run 유지, 중단된 대상 실행의 상태 유지, 잘못 제출한 실행의 영구 중단, 그 실행을 예약한 lake에서도 재사용 거부, 잠금·측정·게시·포인터 교체 0건을 확인한다. 같은 물리 data 루트를 보는 두 backend 인스턴스의 정상 게시와 파티션 이동·manifest 조회·자원 측정·활성 기준값 조회 중 대상이 바뀌는 경계도 각각 검사한다.

### M1 시험 이력

작업 사본 루트에서 아래 공통 실행부와 실행별 전용 임시 디렉터리를 사용했다. 예외 원문과 캡처 출력은 숨기고, 중간 실패 위치는 파일·행·예외 클래스만 확인했다.

```bash
pytest_m1_a() {
  PYTHONDONTWRITEBYTECODE=1 \
  PYTHONPATH=/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/v15-backend-binding-m1-dev/src \
  /home/skh/projects/ecommerce-log-data-platform-main-722c025/.venv/bin/python \
    -m pytest -q -c pyproject.toml -p no:cacheprovider --tb=no --show-capture=no "$@"
}

pytest_m1_a --basetemp="$(mktemp -d)" tests/test_v15_publication_execution.py::test_other_lake_claim_cannot_publish_aborted_target_run
pytest_m1_a --basetemp="$(mktemp -d)" tests/test_v15_publication_execution.py -k 'other_lake_claim or (changed_target and not baseline) or each_write_rechecks_claim'
pytest_m1_a --basetemp="$(mktemp -d)" tests/test_candidate_protection.py tests/test_bronze_runs.py tests/test_run_metadata.py tests/test_run_budget.py tests/test_run_claims.py
pytest_m1_a --basetemp="$(mktemp -d)" tests/test_v15_publication_execution.py::test_same_data_root_accepts_another_backend_instance
```

- 제품 수정 전 교차 루트 회귀 `1 failed in 0.11s`. 콜백 경계를 포함한 추가 RED `5 failed, 35 deselected in 0.15s`. 교차 루트와 기준값 콜백 경계에서 필요한 실행 자격 예외 없이 게시가 반환됐다. 두 RED 실행 전후 게시 및 Runtime 소스 해시가 일치했다.
- A 수정 후 교차 루트 회귀 `1 passed in 0.11s`. 이전 활성 포인터는 `execution=None` 경로로 준비했다.
- 종전 게시, manifest, 자원, 예약 관련 5개 파일 `165 passed in 0.55s`.
- 파티션 이동, manifest 조회, 자원 측정 중의 대상 변경과 claim 삭제 회귀를 포함해 `6 passed, 34 deselected in 0.17s`. manifest 조회 주입은 기존 활성 이력을 읽는 소유권 검사와 구분하도록 새 run ID에 한정했다.
- 공유 Runtime의 개발 중 판본에서는 같은 루트 정상 게시가 `1 failed in 0.11s`였다. 당시 `attempt_activation`은 상태를 `ACTIVATION_ATTEMPTED`로 바꾼 뒤 교체 콜백을 호출했고 `require_backend`는 `RUNNING`만 허용했다. 교체 콜백 내부의 자격 검사가 실패하는 위치를 확인했다.

위 작업자 실행 시점에는 마지막 교체 콜백에서 자격 검사 호출을 허용하는 Runtime 판본이 선행 조건이었다. 작업자는 C7·프로세스 소스와 원반례 파일을 수정하지 않았고 PostgreSQL·외부 서비스·운영 데이터를 사용하지 않았다.

### 부모의 Runtime R2 연결 및 실제 호환 재검산

Runtime 후속 3파일(`v15-backend-runtime-m1-review-r2`)은 `require_backend` 확인 API만 RUNNING 및 ACTIVATION_ATTEMPTED에서 허용한다. stage·publish·활성화의 작업 진입은 계속 RUNNING으로 제한한다. 원래 정상 게시 실패는 부모도 `1 failed in 0.21s`로 재현한 뒤 수정했으며, 기존 고정본은 보존했다.

부모가 직접 읽고 실행한 결과는 다음과 같다.

- 개발 사본 Runtime·예약·게시·C 계약·월분할·CLI 관련 6개 시험 파일: `193 passed in 16.50s`.
- `dbb0d3e` + Runtime R2 3파일 + A 변경 3파일만으로 만든 새 frozen/offline 환경(`v15-publication-backend-m1-review-r3`): `902 passed in 29.70s`.
- 위 조합에 바이트가 불변인 C7·프로세스 R2 2파일을 연결한 별도 새 frozen/offline 환경(`v15-backend-m1-compatibility`): `932 passed, 8 deselected in 32.84s`.
- 동일 호환 사본에 승인 부모의 기존 PG fixture만 연결하여 직렬 실행: 프로세스·강제 종료 `9 passed in 27.53s`, 월분할/CLI `5 passed in 2.00s`, 기존 게시 PG `31 passed in 5.93s`. PG 시험은 모두 종료 코드 0이며 skip·경고가 없었다. 원격 서버나 새 서비스를 시작하지 않았다.

로컬 회귀는 `PYTHONPATH=$PWD/src`, 해당 사본 `.venv/bin/python -m pytest -c pyproject.toml -p no:cacheprovider --ignore=tests/test_stage0_docker.py --ignore=tests/test_bronze_runs_postgres.py --ignore=tests/test_monthly_pipeline_postgres.py --ignore=tests/test_secret_scan.py -k 'not test_postgres' -q -rs`로 실행했다. 실제 PG는 부모 scratch의 `check_candidate_v14_pg.py <사본> <시험 파일>`로 후보 import 경로를 확인한 뒤 기존 PG에 실행했다. 접속값·환경 파일은 복사하거나 출력하지 않았다.

게시 검토·저장 범위는 `src/lake_io/bronze_runs.py`, `tests/test_v15_publication_execution.py`, 이 보고서의 정확 3파일이다. Runtime R2는 별도 선행 검토이며 C7·프로세스 2파일도 별도 범위로 유지한다. 영수증은 `v15-publication-backend-m1-review-r3-hashes.json`, 통합 의존성은 `v15-backend-m1-compatibility-hashes.json`, PG 결과는 `v15-backend-m1-compatibility-pg-results.json`에 기록한다.

이 결과는 fixture 호환 증거이고 Veri 명시 승인, 실원본 분할·게시, 월 규모 운영 예산, 전체 1단계 게이트를 대신하지 않는다. 이전 프로세스 고정본의 PG 2실패 원인은 새 성공으로 덮지 않으며 이력을 유지한다.

## R3 M2 대상 자격 거부와 잠금 정리 진단

Veri probe에서 일반 게시 오류 대조군은 통과했고, 대상 자격 거부와 잠금 해제 실패가 겹치는 케이스만 실패했다. 자격 오류를 `ExitStack` 내부에서 즉시 재전파하면 `_enter_lock.release`가 잠금을 해제하고 진단을 누적해도 호출자는 그 진단을 받지 못했다.

`ExitStack` 해제가 끝난 뒤 원래 `RunExecutionError` 객체를 그대로 전파한다. 기존 직접 예외의 `add_note` 방식으로 수집한 정리 오류마다 클래스만 별도로 기록한다. 오류 원문과 접속값은 기록하지 않는다. 일반 게시 오류의 `BronzePublishError.diagnostics` 및 활성화 결과 세 분류는 기존 흐름을 따른다.

정식 회귀는 실제 대상 자격 검사에서 발생한 예외 객체의 동일성, 전역·파티션 잠금 해제 및 두 정리 진단의 순서, 오류 원문 미포함, 임시 포인터 삭제, 활성 포인터 교체 0건과 이전 활성 run 유지, 중단된 실행의 재사용 거부를 확인한다.

### R3 M2 시험 명령

기존 분리 개발 사본에서 위 `pytest_m1_a` 실행부를 사용했다. Veri probe는 같은 Python과 pytest 옵션으로 실행하고, 개발 사본의 fixture를 등록하려고 `PYTHONPATH`에 `tests`를 더했다.

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$PWD/src:$PWD/tests" \
  /home/skh/projects/ecommerce-log-data-platform-main-722c025/.venv/bin/python \
  -m pytest -q -c pyproject.toml -p no:cacheprovider -p conftest --tb=no --show-capture=no \
  --basetemp="$(mktemp -d)" /home/skh/.hermes/profiles/veri/cache/scratch/test_a_r3_guard_cleanup_review.py

pytest_m1_a --basetemp="$(mktemp -d)" tests/test_v15_publication_execution.py::test_target_guard_failure_preserves_lock_cleanup_diagnostics
pytest_m1_a --basetemp="$(mktemp -d)" tests/test_v15_publication_execution.py::test_target_guard_failure_preserves_lock_cleanup_diagnostics tests/test_v15_publication_execution.py::test_other_lake_claim_cannot_publish_aborted_target_run tests/test_v15_publication_execution.py::test_activation_result_and_diagnostics_revoke_authority
pytest_m1_a --basetemp="$(mktemp -d)" tests/test_v15_publication_execution.py tests/test_candidate_protection.py tests/test_bronze_runs.py tests/test_run_metadata.py tests/test_run_budget.py tests/test_run_claims.py tests/test_run_execution.py
pytest_m1_a --basetemp="$(mktemp -d)" --ignore=tests/test_stage0_docker.py --ignore=tests/test_bronze_runs_postgres.py --ignore=tests/test_monthly_pipeline_postgres.py --ignore=tests/test_secret_scan.py --ignore=tests/test_v15_cross_backend_veri_probe.py -k 'not test_postgres'
```

- 제품 수정 전 실제 RED는 Veri probe `1 failed, 1 passed in 0.24s`, 정식 회귀 `1 failed in 0.22s`였다.
- 제품 수정 후 Veri probe 두 케이스가 `2 passed in 0.26s`였다.
- 대상 guard·교체 0건·정리 진단과 활성화 결과 세 분류를 지정한 회귀는 `7 passed in 0.71s`였다.
- 게시·잠금 더블·메타데이터·자원·예약·Runtime 시험은 `270 passed in 14.33s`였다.
- 비PG 로컬 회귀는 `933 passed, 8 deselected in 34.43s`였다. C7과 비PG 프로세스 시험을 포함했다. 실행 전후 공유 Runtime·pipeline 소스와 C7·프로세스 시험, A 게시 소스·시험의 해시가 일치했다.

변경 범위는 게시 소스, 정식 게시 시험과 이 보고서 세 파일이다. Runtime·C7·프로세스 파일, 독립 probe, 기존 고정본은 그대로 사용했다. 위 결과는 작업자 로컬 실행이며, 아래는 이후 부모의 별도 검산이다.

### 부모의 R4 독립 검산

부모가 보존된 R3 고정본에 같은 Veri probe를 실행해 `1 failed, 1 passed in 0.24s`로 정리 진단 유실을 재현했다. 승인 기준 `dbb0d3e`와 바이트가 불변인 Runtime R2 3파일 위에 A 수정 3파일만 복사한 `v15-publication-cleanup-m2-review-r4`에서 새 frozen/offline 환경을 만들었다.

- 같은 독립 probe: `2 passed in 0.26s`.
- R4 독립 로컬 회귀: `903 passed in 29.77s`.
- 기존 C7·프로세스 2파일을 해시 불변으로 붙인 별도 새 frozen/offline 사본 `v15-cleanup-m2-compatibility`: `933 passed, 8 deselected in 33.26s`.
- 같은 호환 사본의 기존 PG 직렬 검산: 프로세스·강제 종료 `9 passed in 27.20s`, 월분할/CLI `5 passed in 1.96s`, 게시 `31 passed in 5.78s`. 세 명령 모두 종료 코드 0, skip·경고 0이다. 새 PG 서비스나 환경 파일 복사 없이 승인된 부모 fixture를 사용했다.

probe는 앞 절 명령의 Python을 각 고정본 `.venv/bin/python`으로 바꿔 실행했다. 로컬 회귀는 앞서 기록한 PG2·Docker·secret pytest 제외 및 `-k 'not test_postgres'` 명령을 동일하게 사용했다. 실제 PG는 `check_candidate_v14_pg.py <호환 사본> <시험 파일>`에서 후보 import를 검증한 뒤 실행했다.

정확 3파일과 Runtime 의존성 SHA는 `v15-publication-cleanup-m2-review-r4-hashes.json`, 호환 사본의 Runtime/A/C7/프로세스 SHA는 `v15-cleanup-m2-compatibility-hashes.json`, PG 원출력은 `v15-cleanup-m2-compatibility-pg-results.json`에 기록한다. 이 세 영수증은 부모 scratch에 있다. 시험 후 보고서만 결과를 갱신했으며 제품·시험 바이트는 실행한 것과 동일하다.

부모 검산은 Veri의 M2 종결·명시 통과와 Git 저장을 대신하지 않는다. 이전 실패 이력도 유지한다. 실원본·운영 예산·전체 1단계 게이트는 별도이며 `gate-result.md`나 최종 판정 줄을 생성하지 않았다.
