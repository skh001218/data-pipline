# v15 월분할 프로세스 검증

변경 파일은 `tests/test_v15_pipeline_processes.py`와 이 보고서다. 승인된 §6.1a와 현재 월분할 진입점, 실행 자격, 게시 코드를 읽고 기존 합성 월 입력으로 시험을 작성했다.

## 검증 범위

| 계약 | PostgreSQL 시험 |
| --- | --- |
| 14 | 새 인터프리터의 월분할 실행을 첫 활성화 시도 직전과 실제 활성 포인터 교체 및 디렉터리 fsync 직후에 각각 SIGKILL한다. 부모가 전역·파티션 잠금 보유 및 해제를 확인하고 실제 활성 스냅샷을 재조회한다. 첫 경우 이전 run, 두 번째 경우 교체된 run이 읽혀야 한다. 새 프로세스의 동일 ID 진입은 원본 열기와 교체 전에 거부되어야 한다. 두 경우 모두 불변 manifest는 남는다. |
| 14a | 실제 PostgreSQL 잠금을 획득한 게시 경로의 첫 파티션 게시에 오류를 주입한다. 월분할 실행 범위 안에서 오류를 잡고 `aborted` 상태, 같은 실행의 게시 및 활성화 재시도 거부, 포인터 교체 호출 0건을 검증한다. |
| 16 | 예약 후 첫 입력 읽기 직전 또는 기준값 첫 조회 직전에 후보 실행을 멈춘다. 다른 프로세스가 동일 원본의 승자 run을 활성화한 뒤 후보를 재개한다. 기준값 고정 뒤 변경은 후보를 중단시키고, 첫 조회 전 변경은 정상 기준값으로 받아들인다. 중단 경로에서 실제 정리를 실행해 활성 승자와 현재 파티션 후보를 모두 보존하고 보호 대상이 아닌 이전 버전만 회수하는지 확인한다. |
| 활성화 결과 3분류 | 14a의 교체 전 미활성화 확정에 더해, 교체 시도 오류 뒤 재조회가 이전 run을 가리키거나 재조회에 실패하면 판정 불명인지, 파일 교체 뒤 응답 오류가 발생하면 재조회로 활성화가 확인되는지 검사한다. 진단은 자식 안에서 오류 타입이나 객체 동일성으로 확인한다. |

모든 자식은 `spawn`을 사용한다. 파이프는 단계, 결과 상태, 오류 타입만 전달한다. 부모가 제공하는 `pg_conninfo`는 자식 시작 동안에만 상속 환경으로 넘기고 자식에서 꺼낸 뒤 환경에서 제거한다. 부모·자식 대기와 프로세스 회수에 시간 상한을 두었고, 종료 후 PostgreSQL 잠금 해제는 SQL 잠금 대기와 문장 제한 시간으로 동기화한다.

## 실행 명령과 결과

```bash
pytest_process() {
  TMPDIR=/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/v15-orchestration-integration \
  PYTHONPATH=/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/v15-orchestration-integration/src \
  PYTHONDONTWRITEBYTECODE=1 \
  /home/skh/projects/ecommerce-log-data-platform-main-722c025/.venv/bin/python \
    -m pytest -c pyproject.toml -p no:cacheprovider "$@"
}

pytest_process --basetemp=.pytest-v15-process-red-01 tests/test_v15_pipeline_processes.py --tb=short
pytest_process --basetemp=.pytest-v15-process-smoke-02 tests/test_v15_pipeline_processes.py
pytest_process --basetemp=.pytest-v15-process-collect-03 --collect-only -q tests/test_v15_pipeline_processes.py
pytest_process --basetemp=.pytest-v15-process-local-04 -k 'not test_postgres' tests/test_v15_pipeline_processes.py tests/test_v15_pipeline_claim_contract.py tests/test_v15_publication_execution.py tests/test_monthly_pipeline.py
```

- `red-01`은 자식 시작 도우미를 구현하기 전에 실행해 `NameError`로 1건 실패했다.
- `smoke-02`는 비 PostgreSQL 프로세스 시험 1건을 통과했다. 실제 자식 종료 뒤 새 인터프리터에서 동일 ID가 거부되고 staging과 run manifest가 생성되지 않는 것을 확인했다.
- `collect-03`은 신규 시험 9건을 수집했다. 그중 8건은 기존 `pg_conninfo` fixture를 요구한다.
- `local-04`는 86건 통과, PostgreSQL 시험 8건 제외였다. PostgreSQL fixture를 실행하지 않았으므로 PostgreSQL 시험의 skip 여부도 판정하지 않았다.

## 인계

작성자 실행 시점에는 PostgreSQL 실행이 승인된 fixture 플러그인과 실행 중인 서비스를 사용하는 상위 담당자 검증에 남아 있었다. 아래에 부모의 실제 실행과 추가 변형을 별도로 기록한다. 상위 담당자의 독립 실행 검증과 Veri 리뷰가 필요하다.

## 부모의 실제 PostgreSQL·강제 종료 검산

부모가 시험 코드 전체와 보고서를 읽고 승인된 기존 `tests/conftest.py`를 플러그인으로 등록하는 `check_candidate_v14_pg.py`를 실행했다. 후보 `lake_io` import 경로를 단언한 뒤 실제 실행 중인 PostgreSQL에서 초기 `9 passed in 23.70s`, skip 없음이었다. PostgreSQL 접속 값은 기존 fixture에서만 읽었고 환경 파일을 복사·출력하거나 서비스를 시작하지 않았다.

이어 부모가 교체 전후 SIGKILL 회수 뒤 새 프로세스에서 토큰 없음·다른 토큰·예약 파일의 토큰 복원 시도를 추가했다. 토큰 없는 정상 예약 진입은 `RunClaimExistsError`, 다른 토큰 및 디스크 토큰을 전달한 직접 생성은 복원 생성자가 없어 `TypeError`로 거부된다. 새 프로세스에서 기존 실행 객체를 상속하지 않으며, 토큰·예약 본문은 IPC에 싣지 않는다. 이 변형은 지원 API의 복원 거부를 검사하며 같은 권한의 Python 반사 조작을 막는 보안 인증 시험은 아니다. 실제 제품 코드는 변경하지 않았다.

추가 후 부모 재실행은 `9 passed in 26.79s`, skip·경고 없음이었다. 두 SIGKILL 경계의 활성 포인터 재조회, 같은 ID 재진입 거부, 실제 PG 잠금 보유·회수 후 해제, caught 게시 오류 후 재시도 거부, 기준값 경쟁과 cleanup 보호, 오류 후 결과 분류는 실제 파일 저장소·프로세스·PG로 검산했다. 이름이 PostgreSQL 시험이 아닌 1건도 이 전체 9건에 포함되므로 별도로 합산하지 않는다.

재현은 고정 사본을 `CANDIDATE`로 하여 `TMPDIR=<부모scratch> PYTHONPATH=$CANDIDATE/src PYTHONDONTWRITEBYTECODE=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 <python> <부모scratch>/check_candidate_v14_pg.py $CANDIDATE tests/test_v15_pipeline_processes.py`를 실행하는 것이다. 원래 저장소의 승인 fixture는 이미 실행 중인 서비스만 조회한다. 부모 고정본은 `v15-process-execution-review`이며 정확한 두 파일 해시와 A3·C7 의존성 기록은 `v15-process-execution-review-hashes.json`에 둔다.

이번 검토 범위는 프로세스 시험과 이 보고서 두 파일이다. A3·C7 제품 변경은 선행 별도 검토·승인 대상이다. 전체 실행 관리의 최종 통과, 보안 전체 검사·실마운트·실원본·운영 예산·1단계 전체 게이트는 이 시험 결과만으로 승인 처리하지 않는다.

### 고정본 재실행에서 확인한 미해결 간헐 실패

첫 고정본의 새 frozen 환경 로컬 회귀는 `903 passed, 8 deselected in 34.23s`였으나, 이어진 PG 프로세스 시험은 `2 failed, 7 passed in 20.34s`였다. 두 실패 모두 SIGKILL 이전의 기준 run(`old`) 게시에서 자식이 `BronzePublishError`를 반환한 경우다. 최초 IPC가 오류 클래스만 전달해 그 실행의 원인 종류는 복원하지 못했다. 공유 PG의 다른 검증과 advisory lock 경합 가능성은 있으나 아직 확정하지 않았다. 기존 성공 9건으로 이 실패를 덮지 않는다.

원인 추적을 위해 자식 IPC에 비밀값 없는 활성화 상태·원인 클래스·진단 클래스만 추가했다. 예외 원문·접속 값·토큰은 여전히 전송하지 않는다. 이 진단 보완 후 작업 사본의 PG 재실행은 `9 passed in 27.01s`였지만 첫 고정본 실패의 원인이 증명된 것은 아니다. 후속 고정본은 `v15-process-execution-review-r2`로 분리하며 Veri에게 PG 검증 실행이 겹쳤는지 확인과 직렬 재검산을 요청한다. 이 간헐 실패의 판정과 선행 A3·C7 승인 전에는 v15 전체 통합 게이트를 통과 처리하지 않는다.
