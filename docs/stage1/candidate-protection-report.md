# 후보 보호 구현 보고

승인 계획 v14의 6.1a와 후보 보호 필수 시험 1~10을 격리 사본 `1526a7eb50a35dc752604543453c0dd442468b25`에 적용했다. 계획의 최종 문구를 기준으로 삼고 contract-v2의 보호 및 결과 판정 근거를 대조했다.

## 게시와 회수

- `publish_bronze_run`은 전체 검사 결과와 출력별 행 수를 확인하고 run ID를 원자적으로 예약한다. 전역 잠금 획득 실패도 미활성화로 확정할 수 있도록 예약을 첫 잠금 시도 앞에 뒀다. 예약 전의 입력·저장소 오류는 원래 예외로 전달한다.
- `bronze_split` 잠금 아래 다른 원본의 활성 manifest로 날짜 소유권을 확인한다. 첫 이동 전 대상 파티션 잠금을 사전순으로 모두 잡고 결과 판정까지 유지한다. 빈 출력은 전역 잠금만 사용한다. 포인터 교체 직전에 전역 및 각 파티션의 실제 서버 보유를 확인한다.
- 파일의 상대 경로·크기·SHA-256, 파티션별 행 수, 원본·run 식별자와 검증 합계를 불변 manifest로 기록한다. 활성 스냅샷 독자는 manifest의 정확한 버전을 pin한 뒤 포인터를 재확인한다. 현재 파티션 포인터, 활성 참조, pin의 순서로 읽어야 이 재확인과 cleanup이 함께 동작한다. 보호 조회 중 하나라도 실패하면 tombstone과 삭제 없이 실패한다.
- 결과는 `CONFIRMED`, `NOT_ACTIVATED`, `UNKNOWN`이다. 직접 확인한 교체는 이후 fsync나 해제 오류가 발생해도 확인 상태다. 교체 응답이 유실됐을 때는 같은 run이 재조회된 경우에만 확인한다. 교체 실패의 주원인은 `BronzePublishError.__cause__`로, 동반 오류는 `diagnostics`로 남긴다. 전용 연결만 잠금 코드에서 닫으며, 획득 또는 해제 실패 뒤에도 등록된 모든 잠금을 역순으로 정리한다.
- 게시 중에는 B의 실제 `check_run_budget`을 첫 게시 전, 각 파티션 게시 직후, 활성화 직전에 호출한다. 최종 파티션 목록과 비어 있는 spill 목록을 매번 명시하며 이동과 측정은 단일 호출 흐름에서 수행한다. 중간 산출물은 helper의 전체 run 스캔으로 합산된다. 이 API의 호출 전제는 입력 context와 동일 run의 쓰기·spill 사용이 종료됐다는 것이다. 실행 시작과 배치 경계 검사는 추후 writer 연결에서 호출할 지점이다.

## 수용 시험 배치

| 항목 | 시험 |
| --- | --- |
| 1–2 | 실제 PG busy 및 서버 SQL 오류·연결 종료 뒤의 미게시와 연결 회수, 해제 SQL 오류 뒤 역순 정리, 업무 예외와 해제 진단 보존, 외부 연결 소유권 |
| 3–5 | 이동 직후와 게시 사이 이벤트 경합, 전역·개별·전체 잠금 상실, 게시 중 프로세스 강제 종료 후 이전 활성 스냅샷과 pin 유지 및 실패 후보 회수 |
| 6–7 | 포인터 교체 후 fsync·응답·해제 오류, 다른 run 또는 실패한 재조회, 불변 manifest가 남은 불명 상태에서 동일 ID 재시도 거절 |
| 8–9 | 날짜 소유 경합과 충돌, 날짜 소멸과 빈 출력, maintenance 거부, 실패 후보 잔존 상태의 가용량 하한, 현재 포인터·활성 열거·manifest·pin 조회 실패와 무삭제 및 조회 순서 |
| 10 | 실제 helper의 게시 전·파티션별 게시 후·활성화 직전 검사와 각 지점의 하한 실패, 양수 출력의 파일이 전부 사라진 staging·version 디렉터리 거부. B의 저장소 시험과 함께 이동 전후 합계, 중간 출력, 다른 run 제외, 공존·누락·탐색 오류, 한도 경계 및 data 경로 선택을 검증 |

## 격리 사본 검증 결과

- 최초 RED는 `bronze_runs` 부재로 수집 오류 1건이었다. 게시 시험을 연결한 첫 실행에서 B helper가 staging만 집계하던 시점의 이동 후 검사가 2건 실패했고, 나머지는 57건 통과와 10건 스킵이었다.
- 추가 RED에서 준비되지 않은 data 경로가 포인터 교체 결과 불명으로 분류되는 1건을 재현했다. 예약 실패를 원래 오류로 돌려주는 경계로 수정했다.
- B의 M1 수정본을 읽은 뒤 실제 helper로 양수 출력의 파일 전부가 사라진 두 경계를 재검산해 **2 passed**를 확인했다. 빈 run은 계속 최종 예상 파티션 없이 활성화된다. 이 재검산은 부모의 B 승인과 별개다.
- 최종 회귀는 지정된 가상환경의 `python -m pytest -c pyproject.toml -p no:cacheprovider --basetemp=.pytest-candidate-protection-a-final -q -rs --ignore=tests/test_secret_scan.py`로 실행했다. cwd와 PYTHONPATH는 격리 사본을 사용했다. 결과는 **570 passed, 41 skipped**다. Git을 호출하는 secret scan 파일은 실행에서 제외했고 시험 임시 디렉터리는 보존했다.
- 스킵 41건은 신규 PG 수용 31건과 기존 Docker 10건이다. fixture는 `.env 또는 docker 없음`을 보고했다. 로컬 잠금 대역을 쓴 파일 시험과 B helper의 파일 계량 시험은 실제 PostgreSQL 검증으로 집계하지 않았다.
- 실제 PG 수용, 서로 다른 장치에 lake와 data를 배치한 마운트 실측, 잠금 유지 비용·처리 성능은 미검증이다. B의 단위 시험은 경로별 가용량을 달리 주입해 data 경로 선택을 검증했다. PostgreSQL 세션 잠금은 보유 조회와 파일 교체 사이의 연결 단절까지 막는 fencing을 제공하지 않는다. 제품 CRC·Parquet 호출자 연결과 실제 원본은 이 검산 범위 밖이며, 실PG 재검산과 승인 판단은 부모 Veri가 담당한다.

## A 변경 파일

- 구현 · `src/lake_io/bronze_runs.py`, `src/lake_io/local.py`, `src/lake_io/lock.py`, `src/lake_io/__init__.py`
- 신규 시험 · `tests/test_bronze_runs.py`, `tests/test_bronze_runs_postgres.py`, `tests/test_candidate_protection.py`
- 범용 fixture · `tests/test_lake_io_local.py`, `tests/test_stage0_docker.py`, `tests/test_backend_policy.py`, `tests/test_policy_boundaries_review.py`, `tests/test_staging_scan_errors.py`, `tests/test_raw_archive_integration.py`
- 보고 · `docs/stage1/candidate-protection-report.md`

범용 저장소 fixture를 `silver_events`로 전환했다. 기존 해제 실패 시험은 전용 연결을 사용해 닫힘 단언을 유지하고, 새 PG 시험에서 외부 연결이 유지되는 동작을 검증한다.

## 부모 검산 — Veri 검토 전

부모는 구현 네 파일의 전체 내용 또는 승인 v14 기반과의 diff, 실제 PostgreSQL 시험 전체, 보고서를 읽었다. 보존된 후보 사본에서 전체 회귀를 직접 실행해 `570 passed, 41 skipped in 11.51s`를 확인했다. Git을 호출하는 `test_secret_scan.py`는 제외했고 새로운 부모 전용 basetemp를 사용하여 기존 시험 자료를 삭제하지 않았다.

건너뛴 PG 31건은 기존 승인된 주 프로젝트 fixture를 pytest plugin으로 등록해 별도로 실행했다. 환경 파일과 자격 증명을 복사·출력하지 않았고 새 서비스를 시작하지 않았다. 후보 제품 모듈 import 경로를 assertion으로 확인했으며, spawn 기반 강제 종료 시험을 위해 부모 실행기에 main guard를 뒀다. 명령 `env TMPDIR=/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch PYTHONPATH=<후보>/src PYTHONDONTWRITEBYTECODE=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python /home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/check_candidate_v14_pg.py`를 주 프로젝트에서 실행한 결과는 `31 passed in 5.60s`, skip 없음이었다.

이 보완은 실제 PG 획득·해제 실패, cleanup 경합, 잠금 상실, 자식 프로세스 강제 종료와 보호, 활성화 결과 분류 및 게시 예산 체크포인트 시험을 포함한다. 기존 Docker 10건과 비밀값 스캔을 이 후보로 전부 재실행한 것은 아니다. 실제 data 별도 마운트, 제품 raw/CRC·Parquet 호출자 연결, 대용량 잠금 비용과 원본 처리는 여전히 미검증이다. B 측정기는 별도 재검토 통과를 받았으나 A의 후보 보호 전체 통과를 대체하지 않으며, A는 현재 Veri 검토 전이다.
