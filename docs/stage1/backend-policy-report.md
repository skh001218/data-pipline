# LocalBackend v10 정책 통합

기준은 `9f7ca0e` 격리 사본의 승인된 기획서 v10 9.1과 8.5다. 먼저 `policy-integration-9f7ca0e` 사본에서 구현·시험했으며, 아래 부모 세션 검산 후 주 작업 트리에 적용했다. v12의 새 run 스냅샷 기능은 이번 변경에 포함하지 않았다.

## 변경 내용

- `LocalBackend(root, *, policy: DatasetPolicy)`는 정책의 정확한 타입을 검사한다. 인스턴스의 읽기 전용 `policy` 속성과 내부 슬롯은 일반 속성 대입·삭제 및 재초기화로 교체할 수 없다. `lake_io`에서 `DatasetPolicy`를 공개한다.
- `staging_dir`, `publish`, `cleanup`은 작업 전에 정책을 검사한다. staging은 기존 이름 검사를 먼저 유지한다. publish와 cleanup은 정책 검사 뒤 기존 잠금 검사로 진행한다. 차단 시험에서 사전에 만들어 둔 staging과 이전 포인터, 버전 파일, tombstone이 그대로 남는지 확인했다.
- `manifest`, `files_of`, `list_versions`, `pin_read`, `unpin`, `reading`의 데이터셋 이름을 쓰기 모드와 독립적으로 검증한다. 요청이나 manifest의 경로 구성 요소와 버전·pin 경로에 기존 이름·루트 검사를 적용한다.
- maintenance cleanup은 기존 현재본·보존 기간 내 직전본·pin 보호, 삭제 직전 잠금 재확인, tombstone 기록을 사용한다. raw 수집은 기존 collector 마운트 계약을 사용한다.
- 동시에 주 작업 트리에 들어간 공통 `_scan_staging` 수정과 일치하도록 `os.walk(..., onerror=fail_scan)`에서 탐색 오류를 전파한다. 기존 포인터·후보 staging 보존 시험은 사본의 `test_lake_io_local.py`에, 루트·하위 디렉터리의 과소 측정 방지 시험은 `test_staging_stats.py`에 반영했다.
- 격리 경로에서 초기 동시성 회귀 실행은 기존 읽기 하한 100회를 밑돌았다. 게시 횟수를 늘려 본 실행에서는 pin 재시도 상한을 밟았다. 최종 시험은 기존 150회 게시 및 모든 회귀 단언을 유지하고, 연속 게시 5회마다 시험 전용 간격을 추가했다. 포인터가 바뀌어 pin이 실제로 재시도됐다는 단언도 추가했다. 제품의 재시도 및 게시·정리 로직은 그대로다.

## 사본 단계의 변경 파일 목록

- `src/lake_io/local.py`
- `src/lake_io/__init__.py`
- `tests/test_lake_io_local.py`
- `tests/test_stage0_docker.py`
- `tests/test_raw_reader.py`
- `tests/test_staging_stats.py`
- `tests/test_backend_policy.py`
- `tests/test_policy_boundaries_review.py`
- `docs/stage1/backend-policy-report.md`

## 실제 시험 출력

실행기는 지정된 `/home/skh/projects/ecommerce-log-data-platform/.venv/bin/python -m pytest`를 사용했다. cwd, `PYTHONPATH`, `-c`, pytest 임시 파일은 사본을 향하게 설정했고, 로드된 `lake_io.local` 경로도 사본임을 확인했다. 환경 파일은 존재 여부만 검사했다.

TDD 표적은 `tests/test_backend_policy.py`와 `test_scan_failure_keeps_pointer_and_candidate_in_staging`, `test_scan_error_is_not_reported_as_partial_measurement`였다. 첫 실행에서 생성자 필수 정책과 공개 export가 빠져 있었고 탐색 오류 세 사례에서 `PermissionError`가 전파되지 않았다.

```text
FF....FFFFFFFFFFFFFFFFFF                                                 [100%]
20 failed, 4 passed in 0.24s
```

생성자와 fixture를 연결한 뒤에는 읽기·쓰기 진입점 검증과 탐색 오류 전파가 빠져 연산 경계 회귀가 계속 실패했다.

```text
......FFFFFF...FFFFFFFFF                                                 [100%]
15 failed, 9 passed in 0.61s
```

진입점 검증과 탐색 오류 전파를 구현하고 표적을 다시 실행했다.

```text
........................                                                 [100%]
24 passed in 0.57s
```

초기 통합의 회귀 실행 인자는 `tests --ignore=tests/test_secret_scan.py -q -rs`였다.

```text
........................................................................ [ 19%]
........................................................................ [ 38%]
........................................................................ [ 58%]
........................................................................ [ 77%]
........................................................ssssssssss...... [ 97%]
...........                                                              [100%]
=========================== short test summary info ============================
SKIPPED [1] tests/test_stage0_docker.py:18: .env 또는 docker 없음
SKIPPED [1] tests/test_stage0_docker.py:45: .env 또는 docker 없음
SKIPPED [1] tests/test_stage0_docker.py:67: .env 또는 docker 없음
SKIPPED [1] tests/test_stage0_docker.py:83: .env 또는 docker 없음
SKIPPED [1] tests/test_stage0_docker.py:97: .env 또는 docker 없음
SKIPPED [1] tests/test_stage0_docker.py:105: .env 또는 docker 없음
SKIPPED [1] tests/test_stage0_docker.py:126: .env 또는 docker 없음
SKIPPED [1] tests/test_stage0_docker.py:156: .env 또는 docker 없음
SKIPPED [1] tests/test_stage0_docker.py:174: .env 또는 docker 없음
SKIPPED [1] tests/test_stage0_docker.py:199: .env 또는 docker 없음
361 passed, 10 skipped in 7.67s
```

## 적용 시 충돌 지점 및 미검증 범위

- 원본의 동시 변경과 겹치는 파일은 `src/lake_io/local.py`와 `tests/test_staging_stats.py`다. 사본의 `_scan_staging` 및 과소 측정 시험 본문이 주 작업 트리와 일치함을 확인했다.
- 주 작업 트리의 별도 `tests/test_staging_scan_errors.py`에는 사본 `tests/test_lake_io_local.py`에 옮긴 것과 같은 회귀가 있다. Dev가 적용할 때 기존 별도 파일을 유지한다면 그 파일의 생성자에도 `policy=DatasetPolicy("real")` 주입이 필요하며 중복 시험 위치를 정해야 한다. 주 작업 트리의 세 파일 및 staging stats 보고서에는 자동 덮어쓰기나 병합을 하지 않았다.
- Docker 및 실 PostgreSQL 10건은 사본에 환경 파일이 없어 건너뛰었다. Git·Docker를 호출하는 `tests/test_secret_scan.py`의 6건은 실행 대상에서 제외했다. 실제 raw, v11/v12 run manifest·active pointer·특정 버전 pin 및 bronze_split 전역 잠금은 이번 범위 밖이다.

## 부모 세션 경계 검산 및 주 작업트리 적용

데브가 후보 소스·기존 파일의 diff·시험을 읽고 독립 시험을 추가했다. 초기 후보는 다음 세 사례가 모두 실패했다.

1. fault staging 이름이 real staging을 가리키는 내부 심볼릭 링크
2. fault 데이터셋 디렉터리가 real 버전 디렉터리를 가리키는 내부 심볼릭 링크
3. 요청과 다른 등록 데이터셋의 identity를 가진 파티션 manifest

후보를 수정하여 data 경로의 링크 별칭을 루트 안팎 모두 거부하고 요청 dataset·partition과 manifest identity를 대조했다. 원래 세 반례와 포인터·파일·pin·tombstone·권한 오류 경계 시험을 포함한 검산을 수행했다. 부모 세션이 사본에서 관련 61개 시험을 실행해 모두 통과했다(7.55초).

주 작업트리 적용 시 이미 저장된 공통 scanner fail-closed 수정은 유지했다. 별도 `tests/test_staging_scan_errors.py`를 보존하고 사본이 `test_lake_io_local.py`에 추가했던 중복 시험은 옮기지 않았다. 사본에 없던 `tests/test_raw_archive_integration.py`와 기존 별도 scanner 시험에는 필수 정책 인자만 추가했다.

주 작업트리 최종 시험:

```text
$ uv run pytest --ignore=tests/test_intermediate_parquet.py -q -rs
439 passed in 16.68s
```

Docker·PostgreSQL 및 비밀값 검사 회귀를 포함하며 skip은 없었다. 제외한 `test_intermediate_parquet.py`는 다른 Paseo 세션에서 개발 중인 별도 기능으로, 이번 정책 통합 검증 범위 밖이다. `git diff --check`도 통과했다. 제품의 쓰기·읽기 정책 검증을 우회한 실데이터 게시, v12 run manifest·활성화·정확 버전 pin은 아직 구현·검증하지 않았다. 정적 경로 검사는 확인 시점의 링크를 거부하며, 호스트가 검사와 I/O 사이에 경로를 바꾸는 모든 경쟁을 원자적으로 차단한다고 주장하지 않는다.

위 초기 주 작업트리 실행 당시에는 Veri 검토 전이었다. 현재 판정은 아래 최종 확인을 따른다.

## pin 탐색 권한 오류 대응 (재검토 요청)

Veri의 추가 검산에서 pin 디렉터리 접근 오류가 `Path.glob`에 의해 숨겨져 보호 버전이 누락되는 반례가 보고됐다. 데브가 readers 루트와 특정 보호 버전 디렉터리의 `scandir`에 PermissionError를 주입해 수정 전 두 시험이 실패함을 재현했다.

- pin 탐색에서 `glob`을 없애고 오류 처리기를 둔 명시적 트리 순회를 사용한다. 권한·기타 탐색 오류는 전파되어 cleanup이 버전 삭제나 tombstone 생성을 시작하지 않는다. 메타데이터 경로의 링크·특수 파일과 잘못된 pin 형식도 실패한다.
- 정상 독자가 unpin한 토큰이 열거 직후 사라지는 경우는 읽기 종료에 따른 보호 해제이므로 FileNotFoundError만 허용한다. 처음에 staging용 완전 탐색기를 그대로 재사용한 구현은 이 정상 경쟁에서 실패해 기존 동시성 시험을 깨뜨렸고, 해당 구현은 폐기했다. staging 후보 파일의 탐색 오류 처리는 완화하지 않았다.
- 새 `tests/test_cleanup_pin_scan_errors.py`는 권한 오류 두 경로에서 현재 포인터·모든 버전·보호 파일·pin·tombstone 무변경을 검증하고, 정상 unpin 직후 사라진 토큰은 정리를 막지 않는 결정적 경쟁 시험도 포함한다.
- 최종 직접 실행: 새 pin 시험과 기존 저장소 회귀 16개 통과(7.67초), 별도 중간 Parquet 시험 33개 통과, 전체 475개 통과(17.88초), `git diff --check` 통과. 이번 전체 실행에는 앞서 제외했던 개발 중 시험도 포함됐고 skip은 없었다.

### Veri 최종 확인 — 2차 통과

필수 정책·정적 읽기 경계 통합과 pin 탐색 fail-closed 수정은 Veri 2차 검토에서 명시적 통과했다. 정책·경계·pin 오류·기존 로컬 저장소·raw reader·staging 측정·탐색 오류·raw/압축 통합 표적 시험 106개를 독립 실행해 모두 통과했다. 설명 주석·docstring은 한글이며 코드와 일치한다.

실제 pin 디렉터리 권한 제거 반례도 다시 실행해 PermissionError 전파, 보호 파일·현재 포인터 유지 및 tombstone 미생성을 확인했다. 정상 unpin 직후 토큰 소멸은 결정적 경쟁 시험으로 구분했다. 해당 pin 누락은 새 정책이 도입한 회귀가 아니라 기존 glob 탐색의 잠재 결함이며 이번에 수정됐다. 실제 원본에서 유실이 있었는지는 확인하지 않았고 원본에는 접근하지 않았다.

전체 475개 및 과거 TDD·사본 실행은 작성자 기록이며 Veri가 독립 재현한 것은 아니다. Veri의 106개 실행에는 Docker/PostgreSQL·별도 intermediate 시험을 포함하지 않았다. v12 run manifest·활성화·정확 버전 pin·공유 bronze_split 잠금·전체 게시 게이트와 1단계 전체 통과는 이번 승인 범위 밖이다. 별도 Git 저장 인계에 따라 승인된 정책 통합 12파일만 로컬 커밋하며 push와 다른 기능 포함은 금지한다.

## 독립 경계 검토 반영

기존 루트 포함 검사는 심볼릭 링크를 거친 최종 경로만 비교했다. 따라서 허용 이름이 같은 data 루트의 다른 데이터셋을 가리킬 수 있었다. data 경로는 이제 루트부터 대상까지 각 구성 요소를 `lstat`으로 확인해 루트 안팎의 링크를 거부한다. 범위 밖 경로와 상위 경로 요소도 거부한다. 권한 오류는 그대로 전파하고, 아직 생성하지 않은 경로를 처리하기 위해 파일 없음만 허용한다.

게시에서는 staging 생성·버전 이동 전에 버전·포인터·tombstone 경로를 검증한다. 버전 목록과 파일 읽기, pin 등록·해제·run 정리, tombstone도 같은 경계 검사를 사용한다. manifest의 데이터셋·파티션은 등록 검사를 거쳐 요청 값과 정확히 일치해야 한다. 등록된 다른 데이터셋이나 파티션을 가리키면 `ManifestError`를 발생시키며, 잘못된 요청에 pin을 만들지 않는다.

Dev의 원래 세 단언을 유지했고, 포인터 별칭의 게시 전 거부, 버전 및 파일 별칭, pin과 tombstone의 별칭, 파티션 불일치, 경로 검사 권한 오류를 시험에 추가했다. raw 경로, 정책 모델, 잠금·pin·정리 알고리즘은 기존 흐름을 유지한다. 경로 검사는 관측한 링크를 거부하며, 적대적인 호스트가 검증과 실제 I/O 사이에 경로를 바꾸는 상황에 대한 원자적 보장을 제공하지 않는다.

### 경계 수정 전 실제 출력

`tests/test_policy_boundaries_review.py -q --tb=short`의 기존 세 사례에서 다음 실패를 재현했다.

```text
FFF                                                                      [100%]
FAILED tests/test_policy_boundaries_review.py::test_staging_alias_cannot_cross_dataset_policy
FAILED tests/test_policy_boundaries_review.py::test_version_alias_cannot_publish_inside_real_dataset
FAILED tests/test_policy_boundaries_review.py::test_manifest_identity_matches_requested_dataset_and_partition
3 failed in 0.07s
```

첫 두 사례는 `DID NOT RAISE PathEscapeError`, 세 번째는 `DID NOT RAISE ManifestError`였다. 추가 경계 시험을 먼저 보강한 실행은 `10 failed in 0.23s`였고, 버전 목록에서 별칭을 거부한다는 단언도 적용 전에 `1 failed in 0.05s`였다.

### 경계 수정 후 실제 출력

```text
$ python -m pytest ... tests/test_policy_boundaries_review.py -q
..........                                                               [100%]
10 passed in 0.18s

$ python -m pytest ... tests/test_policy_boundaries_review.py tests/test_backend_policy.py tests/test_lake_io_local.py tests/test_staging_stats.py -q -rs
.............................................................            [100%]
61 passed in 7.72s
```

최종 회귀의 실행기와 격리 설정은 앞 절과 같다. `tests --ignore=tests/test_secret_scan.py -q -rs`의 실제 출력은 다음과 같다.

```text
........................................................................ [ 18%]
........................................................................ [ 37%]
........................................................................ [ 56%]
........................................................................ [ 75%]
..................................................................ssssss [ 94%]
ssss.................                                                    [100%]
=========================== short test summary info ============================
SKIPPED [1] tests/test_stage0_docker.py:18: .env 또는 docker 없음
SKIPPED [1] tests/test_stage0_docker.py:45: .env 또는 docker 없음
SKIPPED [1] tests/test_stage0_docker.py:67: .env 또는 docker 없음
SKIPPED [1] tests/test_stage0_docker.py:83: .env 또는 docker 없음
SKIPPED [1] tests/test_stage0_docker.py:97: .env 또는 docker 없음
SKIPPED [1] tests/test_stage0_docker.py:105: .env 또는 docker 없음
SKIPPED [1] tests/test_stage0_docker.py:126: .env 또는 docker 없음
SKIPPED [1] tests/test_stage0_docker.py:156: .env 또는 docker 없음
SKIPPED [1] tests/test_stage0_docker.py:174: .env 또는 docker 없음
SKIPPED [1] tests/test_stage0_docker.py:199: .env 또는 docker 없음
371 passed, 10 skipped in 7.84s
```

기존 루트 밖 링크 회귀와 staging 권한 오류 세 사례도 다시 통과했다. 권한 오류는 fixture 주입으로 확인했으며, 실제 컨테이너·PostgreSQL은 환경 파일 부재로 건너뛰었다. 비밀값 스캔 시험 6건은 Git·Docker 호출을 피하기 위해 실행 대상에서 제외했다. 주 작업 트리에는 적용하지 않았다.
