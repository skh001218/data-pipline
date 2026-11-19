# 0단계 검토 1차(Veri, 커밋 f482d1e) 대응 내역

판정: 0단계 게이트 **통과 보류** (높음 2, 중간 3, 낮음 정리 제안)

| 검토 항목 | 문제 | 반영 위치 | 대응 | 확인 |
|---|---|---|---|---|
| **H1** 동시 `register_read()` 등록 유실 | run 단위 JSON 하나를 읽고-추가-교체해 동시 등록이 서로를 덮어씀 → 사용 중 버전 삭제 가능 | `src/lake_io/local.py` (`pin_read`, `reading`, `unpin`, `_pinned_versions`, `cleanup`, `publish`) | ① 등록을 `(run_id, dataset, partition, version)`마다 독립 파일로 변경 ② `pin_read`: 포인터 읽기 → pin 생성 → 포인터 재확인(바뀌었으면 pin 삭제 후 재시도) ③ `reading()` 컨텍스트 매니저로 묶음 ④ publish·cleanup 은 같은 파티션 잠금을 인자로 받아 강제 → 정리 중 포인터 불변 ⑤ 정리한 버전은 tombstone 으로 남겨 버전 이름 재사용 거부(포인터가 같은 버전으로 돌아오지 않음 보장). 독자는 잠금 없이 읽음 | `test_concurrent_pins_from_same_run_are_all_kept`, `test_reads_survive_concurrent_publish_and_cleanup`(게시+보존 0초 정리 150회 × 독자 6), `test_publish_refuses_reused_version_names_and_empty`, `test_publish_and_cleanup_require_matching_lock`. 변형: 재확인 제거·공유 JSON 복귀·잠금 강제 제거 모두 탐지 |
| **H2** pre-commit 검사가 많은 staged 파일에서 생략 | `grep -q` + `pipefail` → SIGPIPE 를 "변경 없음"으로 처리, exit 0 | `scripts/secret-scan.sh` | 변경 유무를 `git diff --cached --quiet` 종료 코드로 판단(0/1/오류 구분, 오류는 실패), 검사는 gitleaks `git --pre-commit --staged` 모드로 실행. 작업 트리 복사의 `|| true` 제거, 지운 추적 파일만 명시적으로 건너뜀 | `tests/test_secret_scan.py` 5개(3,000개 staged 정상·누출, 변경 없음, 작업 트리, git 오류). 1차 스크립트로 돌리면 3개 실패 |
| **M1** SQL 오류 트랜잭션에서 unlock 실패, 잠금 잔존 | 일반 트랜잭션 연결이 aborted 되면 unlock SQL 실패, 원래 예외도 가려짐 | `src/lake_io/lock.py` | 잠금 전용 autocommit 연결만 허용(아니면 `ValueError`), `PartitionLock.connect()` 제공, unlock 실패 시 연결을 닫아 서버가 해제하게 함, 본문 예외는 그대로 전파, 호출자 트랜잭션을 rollback 하지 않음 | `test_lock_requires_dedicated_autocommit_connection`, `test_lock_released_on_body_exception_and_sql_error`(본문 예외·SQL 오류·연결 종료), `test_unlock_failure_closes_connection`, `test_real_lock_serializes_publishers_across_processes` |
| **M2** staging 내부 symlink 게시 | 링크를 따라가 게시한 뒤 독자에서 거부 | `src/lake_io/local.py` (`_scan_staging`, `_open_nofollow`) | 게시 전에 staging 전체를 `lstat` 으로 검사해 파일·디렉터리 심볼릭 링크와 특수 파일 거부, 해시 계산은 `O_NOFOLLOW` | `test_staging_symlink_rejected_and_pointer_kept[file/dir]` (이전 포인터 유지·버전 디렉터리 미생성 확인). 변형: 검사 제거 시 2건 실패 |
| **M3** 강제 종료 시험의 이름과 실제 중단 지점 불일치 | 파일을 다 쓴 뒤 종료, `sleep(1)` 추정 | `tests/test_lake_io_local.py` (`test_kill_mid_write_keeps_pointer`), `docs/stage0/report.md` | ① 두 번째 파일을 절반만 쓰고 `partial` 신호 → 종료 ② publish 의 `before_pointer_replace` 훅에서 신호 → 종료. 두 경우 모두 신호 수신 후 중단 지점 상태(절반 크기 파일 / 버전 디렉터리·임시 포인터 존재)를 확인하고 SIGKILL. 시험 이름과 보고서 문구를 실제 지점에 맞춤 | 시험 2건 통과 |
| 낮음 1 분류자는 호환 증명이 아님 | — | `docs/stage0/versions.md` | "공식 분류자상 공통 지원 후보"로 표현, 분류자의 의미를 머리말에 명시 | — |
| 낮음 2 다이제스트 기록 vs 태그 실행 | — | `compose.yaml`, `scripts/secret-scan.sh`, `versions.md` | 실행 참조를 `태그@sha256:…`로 고정 | `docker compose config -q`, 시험 전체 통과 |
| 낮음 3 최신 버전 주장의 근거 링크 | — | `versions.md` | 행마다 배포처·메타데이터 링크 추가, "최신 조회까지만 했다" 명시 | — |
| 낮음 4 호스트·컨테이너 patch 버전 차이 | — | `versions.md` | 차이를 표에 명시 | — |
| 주석·코드 일치 | `local.py` "모든 경로 검사", register 전제, lock 오류 경로, 시험 이름 | `local.py`·`lock.py` 모듈 설명, 시험 이름 | 실제 보장 범위·사용 계약·정리 보호 근거를 모듈 설명에 기술 | — |

## 남은 한계(보고서에 기록)
- 경쟁 시험은 무작위 스케줄 기반(반복 실행에서 실패 0, 결함 변형은 매번 탐지).
- 비정상 종료한 독자의 pin 은 남는다(안전 쪽). 오래된 pin 정리는 3단계 `weekly_maintenance`에서.
- 전원 차단 내구성은 미시험.
