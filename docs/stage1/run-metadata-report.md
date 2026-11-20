# 1단계 분할 run 메타데이터 구현·검증 보고서

구현 기준은 사용자 지정 `docs/plan.md` v14 6.1a와 기준선 커밋 `e5b3dcb04da056267345e0e00c0962f1afd25620`이다. 작업 트리의 기획서 v14와 기존 `LocalBackend`, `DatasetPolicy`, split gate를 읽었다. 커밋 대조는 Git 금지 지시에 따라 수행하지 않았다. 이 기록은 부모 검산과 Veri 독립 검토에 제공하는 작성자 실행 결과다. 검증 승인은 별도다.

## 구현 범위

| API | 동작 |
| --- | --- |
| `write_run_manifest(backend, manifest)` | `data/_manifests/_runs/<run_id>.json`에 기록한다. 같은 디렉터리의 임시 파일을 flush·fsync한 뒤 원자적 hard link로 설치한다. 같은 저장소에 이미 기록된 run ID는 원본이 달라도 `FileExistsError`를 내고 기존 파일을 보존한다. |
| `read_run_manifest(backend, run_id, source_file_id=...)` | JSON 구조, 요청 run ID, 선택적으로 요청 원본 ID를 확인한다. 대상 파일이 없으면 `None`을 반환한다. |
| `write_active_pointer(backend, source_file_id, run_id)` | 참조 manifest의 존재와 두 식별자를 확인한 뒤 `data/_manifests/_active/<source_file_id>.json`을 교체한다. 같은 디렉터리의 임시 파일을 flush·fsync하고 `os.replace`로 교체한다. 두 쓰기 API 모두 설치 뒤 예약 디렉터리와 data 디렉터리를 fsync한다. |
| `read_active_pointer(backend, source_file_id)`, `list_active_pointers(backend)` | 포인터와 참조 manifest를 검증한다. 최초 미기록 상태는 각각 `None`, 빈 목록으로 표현한다. 열거·접근 오류, 참조 누락, 손상이나 identity 불일치는 오류를 전파한다. 열거는 원본 ID 순서이며 API 내부 임시 파일은 공개 항목에서 제외한다. |

manifest는 run ID, 원본 SHA-256, 파티션별 dataset·partition·version, 파일 상대경로·SHA-256·선택적 바이트 수, 파티션 행 수, 격리 행 수, 원본 레코드 수, 합계 검증 결과를 보존한다. `LocalBackend.publish`의 버전 계약에 따라 version과 run ID가 일치해야 한다. 파티션 형식, 중복 파티션·파일 경로, 원본 행 수와 전체 파티션 행 수, 격리 행 수와 격리 파티션 행 수, 합계 검증 결과가 참인지 확인한다. 빈 출력은 파티션 목록이 비고 두 집계가 0인 manifest로 표현한다. JSON 키와 경로 배치는 이번 모듈 API의 구현 형식이다.

쓰기에는 backend에 고정된 정책을 사용한다. `real` 분할 메타데이터 API에서만 쓰며 `maintenance`와 `fault_test`는 생성과 변경을 거부한다. 조회는 쓰기 정책과 독립적이다. 기존 경로 검사 도우미와 이름 규칙을 재사용한다. 경로 조각은 전체 일치로 검사하고, 심볼릭 링크가 포함된 메타데이터 경로를 거부한다. 최종 파일을 읽을 때 `O_NOFOLLOW` 및 일반 파일 검사도 적용한다.

## 실제 실행 결과

기존 `.venv/bin/python`으로 실행했다. 아래 명령은 바이트코드 생성과 pytest 캐시를 끈다.

```bash
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -p no:cacheprovider tests/test_run_metadata.py -q --tb=no
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -p no:cacheprovider tests/test_run_metadata.py -q
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -p no:cacheprovider --ignore=tests/test_secret_scan.py --ignore=tests/test_stage0_docker.py -m 'not docker' -q
```

| 순서 | 실제 pytest 요약 | 종료 코드 |
| --- | --- | --- |
| manifest 행동 시험 추가, API 스텁 상태 | `39 failed in 0.16s` | 1 |
| manifest 구현 후 | `39 passed in 0.19s` | 0 |
| 활성 포인터·원자 쓰기 오류·JSON null 행동 시험 추가, 포인터 API 스텁 상태 | `29 failed, 39 passed in 0.44s` | 1 |
| 활성 포인터 구현 및 JSON null 처리 후 | `68 passed in 0.65s` | 0 |
| 위 제외 조건의 로컬 회귀 | `689 passed in 11.63s` | 0 |
| 미사용 시험 상수 제거 후 메타데이터 재실행 | `68 passed in 0.63s` | 0 |

합성 파일을 임시 파일시스템의 staging에 쓰고 시험 잠금 `HeldLock`으로 기존 게시 API를 호출해서 반환된 파일 목록·해시의 round trip을 확인했다. 두 작성자를 배리어로 맞춰 같은 run ID에 한 작성자만 성공하는지 확인했다. 원본별 활성화, 후보만 기록한 상태에서 직전 포인터 유지, 빈 run 전환 후 메타데이터에서 이전 날짜 제외, 정책 거부, 경로 이탈과 링크·FIFO, JSON 손상과 참조 누락·불일치, 열거 권한 오류를 시험했다. 원자 연산 경계에 오류를 주입해 교체 전 기존 포인터 유지와 부분 파일 미공개를 확인했다. 교체 이후의 디렉터리 fsync 오류에서는 새 포인터가 재조회됐다.

## 미검증 범위와 확인 질문

- 이 API가 확인하는 것은 메타데이터 구조·참조·집계와 파일 단위 원자 설치다. 게이트 통과, 게시 파일의 존재·내용·해시 대조, 날짜 소유권 검사, 잠금 재확인 후 검증 완료 run만 활성화하는 보장은 게시 오케스트레이터 범위다. 결과 3분류, 안전한 snapshot pin reader, cleanup의 보호 순서 및 경합, 실제 PostgreSQL 잠금 또는 실데이터 실행은 구현·검증 범위 밖이다.
- 디렉터리를 여러 번 조회하는 동안 호스트에서 경로 요소를 교체하는 경쟁, 프로세스 강제 종료, 전원 장애 뒤 파일시스템 복구는 검증하지 않았다. 활성 포인터 열거는 개별 참조를 검증하며 원본 전반을 단일 원자 스냅샷으로 제공하는 보장은 없다.
- Git과 환경 파일에 접근하는 시험을 제외했다. Docker·PostgreSQL 회귀, 비밀값 검사, 실데이터와 운영 lake는 검증하지 않았다.
- **책임 분리 결정 — run ID 생애주기**. Alf의 계약 판단과 Veri의 범위 확인에 따라, manifest 기록 전 최초 사용 기록 및 실패·재시작 뒤 재사용 거부는 오케스트레이터의 실행 관리 책임으로 둔다. 이 저장 API는 이미 존재하는 manifest의 재기록만 원자적으로 거부한다. 최초 사용 기록의 구체적인 영속 방식과 재사용 거부 근거는 후속 실행 관리 계약으로 명시하고 Veri 검증을 받은 뒤 구현해야 한다. 임의 ID 생성만으로 생애주기 보장을 통과 처리하지 않는다.
- **책임 분리 결정 — 활성화 진입 조건**. 이번 묶음은 호출자가 실행 조건을 보장하는 내부 저장·조회 API다. 정책·형식·identity·집계·불변 기록은 API가 강제하고, 신규 실행 여부·전체 검증·전체 게시 완료·잠금 보유·활성화 가능 상태와 이전·실패 run 거부는 오케스트레이터가 강제한다. `DatasetPolicy("real")`만으로 실제 분할 실행 자격을 입증하지 않는다. 실행 상태와 자격의 구체적인 근거는 후속 계약·검증 대상으로 남기며, 이번 승인에 포함하지 않는다.
- **Veri 독립 검토 1차 통과**. 내부 저장·조회 API 범위에서 `tests/test_run_metadata.py`를 직접 실행해 `68 passed in 0.63s`, skip 없음을 확인했다는 검토 결과를 전달받았다. 이는 개발 세션 회귀 결과와 별도 증거다. 추가 오류 주입에서 manifest 설치 후 디렉터리 fsync 오류에도 기록이 이미 존재하고 재조회·중복 기록 거부될 수 있음을 확인했다. 호출자는 쓰기 예외만으로 미기록을 단정하지 않아야 한다. 이 보고서의 책임 분리 갱신은 저장 인계 전 Veri 최종 확인 대상이다.

## 새 승인 의존성 위의 게시 fixture 호환 수정 — 재검토 대상

새 개발 디렉터리 `/home/skh/projects/ecommerce-log-data-platform-main-722c025`의 기준은 `1741ff3f863fd235188693ad4269018c0e9ae9f1`(승인 v15 기획서와 선행 A14·C R2 통합)이다. 공유 원 디렉터리는 변경하지 않았다. 위 실행 표는 이전 독립 기준에서의 역사적 결과이며 새 통합 기준의 결과와 구분한다.

Veri가 발견한 기존 게시 fixture의 호환 실패를 부모가 실제 재현했다. `tests/test_run_metadata.py` 실행은 `1 failed, 67 passed in 0.75s`였고, 실패 원인은 A가 금지한 bronze의 `backend.publish` 직접 호출에서 발생한 `LockRequiredError`다. 기존 API의 금지 조건을 완화하거나 내부 `_publish`로 우회하지 않았다.

metadata 제품 코드의 바이트는 변경하지 않고 해당 시험을 공개 `publish_bronze_run` 정상 경로로 교체했다. 기존 `local_lock_doubles`로 PG 연결만 대체하고, 두 합성 파티션을 한 run으로 게시한 뒤 활성화 확인 상태·진단 없음·잠금 정리와 실제 버전의 파일 목록·바이트 수·해시를 대조한다. 그 목록을 내부 metadata API로 왕복한다. 합성 payload는 Parquet 내용 검증 대상이 아니며 CRC·CSV 검사를 완료했다는 시험 선언을 사용한다. 따라서 이 시험은 실제 PG 또는 입력 검증 증거가 아니다.

수정 파일은 `tests/test_run_metadata.py`, 이 보고서 두 파일이다. 재검토·저장 요청 범위는 변경 없는 `src/lake_io/run_metadata.py`까지 포함한 기존 세 파일이다. 수정 전 세 파일은 부모 scratch `metadata-before-a-fixture-fix`에 원래 해시와 함께 보존했다. `run_output_stats`, A/C 제품 코드, 공유 진행 문서와 기획서는 수정하지 않았다.

기존 lock 기반 의존성으로 `uv sync --frozen --offline` 후 새 개발 디렉터리에서 표적 시험은 `68 passed in 0.65s`, secret scan을 제외한 전체 회귀는 `761 passed, 46 skipped in 17.34s`였다. skip은 A PG31·C PG5·기존 Docker10이며 이 실행에서 보완하지 않았다. 환경 파일 복사·서비스 시작·실원본 처리·Git 작업은 하지 않았다. v15는 설계 승인만 받은 상태이며 이번 fixture 수정은 실행 예약·상태 전이·활성화 자격 구현이나 1단계 통과를 의미하지 않는다.
