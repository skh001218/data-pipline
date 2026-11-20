# v15 run 예약 및 일회성 실행 컴포넌트

기준 스냅샷은 `bd0a74cff80ae51209cc1f41f1810f73ec7e04b5`이며 구현 범위는 기획서 §6.1a 315–333행의 예약 저장소와 실행 자격이다.

## 호출 계약

1. 부모 월분할 진입점은 로컬 backend의 `data`가 초기화된 상태에서 `RunExecution.claim(backend, run_id, source_file_id, code_version=..., read_current_active=...)`를 첫 입력 조회나 staging 쓰기 전에 호출한다. `read_current_active(source_file_id)`는 활성 포인터의 검증된 run ID 또는 포인터가 없는 경우에만 `None`을 반환한다. 조회 오류는 전파한다. 이 함수는 예약의 디렉터리 fsync 직후에 한 번 호출되고 활성화 시 현재값 확인에 다시 호출된다. 첫 조회 결과는 실행 내내 고정된다.
2. `with execution.running():`으로 첫 입력 처리부터 게시 결과 판정과 정리까지 감싼다. 입력 처리와 staging 변경 작업은 `execution.stage(operation)`, 파티션 게시와 불변 manifest 쓰기는 `execution.publish(operation)`으로 감싼다. 작업에 전달할 저장소와 식별자는 예약에 쓴 backend 및 `execution.run_id`, `execution.source_file_id`에 맞춘다. 보호된 호출에서 빠져나오는 예외는 호출자가 이후 잡더라도 실행 자격을 이미 폐기한다. 보호된 호출 내부에서 예외를 잡거나 실패 값을 받은 경우에는 그 자리에서 `execution.abort()`를 호출한다. 잠금 상실이나 예외로 격리한 정리 오류도 이 방식으로 전달한다.
3. 활성 포인터 교체 바로 앞에서 `execution.attempt_activation(replace, input_validated=..., split_gate_passed=..., partitions_published=..., manifest_verified=..., verify_locks=..., verify_budget=...)`를 호출한다. 앞의 네 인자는 완료된 입력 전체 검사(CRC·CSV·행 수·ID 고유성), 분할 합계 게이트, 전체 파티션 게시, 불변 manifest 기록 및 재조회 일치를 각각 입증한 경우에만 `True`로 전달한다. 두 검증 함수는 호출 시 전체 잠금의 실제 보유와 `lake_io.run_budget.check_run_budget`을 각각 확인하고 성공하면 `True`를 반환한다. 오류는 전파한다. 빈 출력도 전역 잠금 확인과 manifest 확인이 필요하다.
4. 모든 진입 조건을 통과하면 상태가 `ACTIVATION_ATTEMPTED`로 바뀌고 `replace` 콜백이 한 번 실행된다. 콜백 진입이 실제 포인터 교체 시점에 해당하도록 교체용 임시 파일 준비는 먼저 끝낸다. 콜백이 예외를 발생시키면 실행은 `ABORTED`가 된다. 정상 교체 후 실행 범위를 정상 종료하면 `FINISHED`, 교체 시도 없이 범위를 종료하면 `ABORTED`가 된다. `ABORTED`와 `FINISHED` 모두 재사용을 거부한다. 콜백 미호출이 확인된 진입 거부와 교체 시작 후 예외를 구분하고, 저장 계층의 v14 결과 3분류는 부모가 적용한다. 확인된 활성화 뒤의 정리 실패가 관측되면 실행 자격은 폐기하고 활성화 결과는 v14대로 보존한다.

예약 파일은 `lake_io.run_claims.create_run_claim`이 작성하고 `verify_run_claim`은 메모리 식별자와 대조만 수행한다. 예약 JSON의 UTC 생성 시각 키는 `created_at`, 코드 버전 키는 `code_version`이다. `RunClaimExistsError`는 기존 ID를, `RunClaimWriteError.claim_exists`의 `True`·`False`·`None`은 쓰기 예외 후의 존재·부재·재조회 실패를 뜻한다. 모든 쓰기 예외는 실행 객체 발급을 막는다. 일반 파일과 경로 유형을 검사하며 같은 이름의 기존 예약이나 manifest는 파싱 없이 차단한다. 디스크에서 실행을 복구하는 API는 없고 실행 객체는 복제·직렬화를 거부한다.

기존 ID 확인 대상은 `_manifests/_claims`, `_manifests/_bronze_run_ids`, `_manifests/_bronze_runs`, `_manifests/_runs`이다. 배타 설치는 새 예약 디렉터리 안에서 직렬화된다. 기존 게시 진입점과 새 진입점이 각자 별도의 예약 프로토콜로 같은 ID를 동시에 쓰는 경우에는 디렉터리 간 원자성이 없으므로 부모 통합에서 단일 예약 진입점을 사용해야 한다. 활성 기준값 비교는 잠금 확인에 더해 수행하는 검사이며 비교와 교체를 묶는 원자적 CAS는 제공하지 않는다.

## Python 검증

각 명령은 스냅샷 루트에서 실행했다.

```bash
TMPDIR=/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/v15-claims-profile-dev PYTHONPATH=/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/v15-claims-profile-dev/src PYTHONDONTWRITEBYTECODE=1 /home/skh/projects/ecommerce-log-data-platform-main-722c025/.venv/bin/python -m pytest -c pyproject.toml -p no:cacheprovider --basetemp=task-a-v15-claims-red-7d23a9 -q tests/test_run_claims.py tests/test_run_execution.py
```

RED는 종료 코드 2였다. 구현 전 두 모듈이 없어 수집 오류가 2건 발생했다.

```bash
TMPDIR=/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/v15-claims-profile-dev PYTHONPATH=/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/v15-claims-profile-dev/src PYTHONDONTWRITEBYTECODE=1 /home/skh/projects/ecommerce-log-data-platform-main-722c025/.venv/bin/python -m pytest -c pyproject.toml -p no:cacheprovider --basetemp=task-a-v15-claims-green-7d23a9 -q tests/test_run_claims.py tests/test_run_execution.py
```

초기 GREEN은 종료 코드 0으로 50건 통과했다.

```bash
TMPDIR=/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/v15-claims-profile-dev PYTHONPATH=/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/v15-claims-profile-dev/src PYTHONDONTWRITEBYTECODE=1 /home/skh/projects/ecommerce-log-data-platform-main-722c025/.venv/bin/python -m pytest -c pyproject.toml -p no:cacheprovider --basetemp=task-a-v15-claims-recheck-red-7d23a9 -q tests/test_run_execution.py -k checked_again
```

추가 RED는 종료 코드 1이었다. 자원 검증 도중 예약이 사라졌을 때 교체가 거부되지 않는 회귀 시험 1건이 실패했다.

```bash
TMPDIR=/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/v15-claims-profile-dev PYTHONPATH=/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/v15-claims-profile-dev/src PYTHONDONTWRITEBYTECODE=1 /home/skh/projects/ecommerce-log-data-platform-main-722c025/.venv/bin/python -m pytest -c pyproject.toml -p no:cacheprovider --basetemp=task-a-v15-claims-final-7d23a9 -q tests/test_run_claims.py tests/test_run_execution.py tests/test_backend_policy.py tests/test_bronze_runs.py tests/test_candidate_protection.py tests/test_run_budget.py
```

최종 GREEN은 종료 코드 0으로 147건 통과했다. 컴포넌트 시험 55건과 기존 로컬 회귀 시험을 포함한다.

| v15 시험 | 컴포넌트에서 실행한 범위 | 통합 상태 |
|---|---|---|
| 11 | 순차 및 link 직전 배리어 경합에서 1건 성공 | PENDING. 실제 월분할 패자 staging 0건 |
| 12 | 실행 진입 및 쓰기 콜백 거부 | PENDING. 실제 staging·manifest·활성화 진입점 |
| 13 | link 이후 및 디렉터리 fsync 오류에서 재조회, 재사용 거부, 재조회 불명 | PENDING. 월분할 오류 연결 |
| 14 | 실행 직접 생성·복제·직렬화 및 파일 존재 시 실행 재발급 거부 | PENDING. 교체 전후 프로세스 강제 종료와 결과 판정 |
| 14a | 게시 콜백 예외를 잡은 뒤 재게시·교체 호출 0건 | PENDING. partition 이동과 manifest 기록을 포함하는 실제 게시 |
| 15 | 조건별 실패에서 교체 콜백 0건 | PENDING. 실제 입력·manifest·잠금·자원 및 결과 판정 연결 |
| 16 | 기준값 조회 전 활성 변경 수용, 조회 후 활성 변경 거부와 권한 폐기 | PENDING. 버전 보호 및 실제 포인터 경합 |
| 17 | maintenance·fault_test의 실제 예약 파일 생성 거부 | PENDING. 월분할 진입점 연결 |
| 18 | 기존 `run_budget` 로컬 회귀 시험 | PENDING. 통합 오케스트레이터 의존성 확인 |

실제 PostgreSQL, 프로세스 강제 종료 및 전체 월분할 검증은 PENDING이다. 확인이 필요한 계약 질문은 없다.

## fork M1 수정 — 컴포넌트 재검토 대기

원래 검토 사본 `run-execution-review-v15-bd0a74c`와 다섯 파일 해시를 보존하고, 부모가 별도 `run-execution-fork-m1-dev`에서 수정했다. fork는 주소 공간을 복제하므로 생성자의 이후 `aborted` 상태가 자식의 실행 객체에 전파되지 않는다. 복제·직렬화 거부만으로 이 상속 경로를 막을 수 없었다.

새 실제 POSIX fork 회귀 12건은 부모가 먼저 `aborted`로 바꾼 뒤 자식의 stage·publish·replace가 각각 호출되지 않아야 하는 세 경우와, 예약 반환·기준값 콜백·running 진입 전·running 검증·stage 검증·잠금 검증·자원 검증·활성 포인터 조회·교체 직전 최종 claim 검증에서 fork한 아홉 경우다. 파이프 준비 신호·select 제한 시간·waitpid로 동기화하고 sleep 추정은 사용하지 않는다. child 결과는 호출 이름·상태·예외 종류만 전달하며 토큰·예약 내용·예외 원문을 출력하지 않는다.

수정 전 직접 실행은 `12 failed, 29 deselected in 0.34s`였다. source `run_execution.py`에서 예약 함수 및 첫 사용자 콜백을 호출하기 전에 소유 PID를 고정하고, 예약·기준값 콜백 반환 후에도 같은 PID인지 검사한다. `running` 진입·예약 재조회 후·각 stage/publish 작업 전후 및 활성화의 검증 콜백 경계와 replace 직전에 소유 PID를 확인한다. 다른 PID이면 상속 객체를 폐기하고 `RunExecutionError`로 거부하며 PID를 자식 값으로 갱신하거나 토큰으로 객체를 복구하지 않는다. 정상 부모는 기존 상태 전이를 유지한다. 이는 동일 권한 프로세스에 대한 보안 인증이나 완전한 fencing을 제공한다는 주장이 아니다.

처음 수정 후 전체 회귀는 `759 passed, 12 warnings in 18.84s`였으며, 경고는 앞선 DuckDB 등의 스레드가 남은 pytest 프로세스에서 fork하는 위험이었다. 경고를 숨기지 않고 각 실제 fork 시험을 새 인터프리터에서 실행하도록 시험 harness를 분리했다. 자식 pytest는 `-W error::DeprecationWarning`을 적용하고 테스트 자체의 실제 `os.fork()`·파이프·상태 단언을 실행한다. 상위 전체 회귀가 만든 라이브러리 스레드는 그 새 인터프리터에 상속되지 않는다.

최종 수정본의 실제 재실행은 fork 표적 `12 passed, 29 deselected in 6.07s`, 컴포넌트 `67 passed in 6.44s`, 로컬 회귀 `759 passed in 24.62s`였고 skip·경고는 없었다. 전체 회귀 제외 파일은 기존과 동일한 `test_stage0_docker.py`, `test_bronze_runs_postgres.py`, `test_monthly_pipeline_postgres.py`, `test_secret_scan.py`다. 과거 55/747 결과를 이번 수정 증거로 재사용하지 않았다.

실제 변경은 `src/ingest/run_execution.py`, `tests/test_run_execution.py`, 이 보고서 세 파일이다. 재검토 묶음은 기존 `src/lake_io/run_claims.py`와 `tests/test_run_claims.py`까지 포함한 정확한 다섯 파일이며 두 파일은 원래 바이트 그대로다. 새 고정본은 부모 scratch `run-execution-fork-m1-review`, 전체 해시와 최종 검산 기록은 `run-execution-fork-m1-review-hashes.json`으로 인계한다. 승인 전 코드 저장·Git·원본·서비스·기획·다른 작업 파일 변경은 수행하지 않았다. 월 단위 진입점 및 A 게시 연결, 실제 PG와 교체 전후 프로세스 강제 종료, v15 전체 통합 게이트는 여전히 별도 검증 대상이다.
