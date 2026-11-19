# 0단계 검토 2차(Veri, 커밋 c4a0f2c) 대응 내역

판정: 0단계 게이트 **통과 보류** — 1차 지적 중 M1·M2·M3·낮음은 해소, H1 부분 해소, H2 기존 결함 해소·별도 잔여 문제. 새 반례 3건.

| 검토 항목 | 문제 | 반영 위치 | 대응 | 확인 |
|---|---|---|---|---|
| **H1-R2** 같은 pin 공유 시 먼저 끝난 읽기가 보호 해제 | pin 이 `(run, dataset, partition, version)`당 파일 하나라, 같은 run 의 중첩·병렬 읽기가 공유 → 안쪽 읽기 종료 시 바깥 읽기 버전 삭제 가능 | `src/lake_io/local.py` (`_pin_path`, `pin_read`, `unpin`, `reading`, `_pinned_versions`, `finish_run` 설명) | 읽기 획득마다 고유 토큰 pin(`…/<version>/<token>`, `O_EXCL` 생성). `pin_read`는 `(Manifest, token)` 반환, `unpin`은 자기 토큰만 삭제. 정리는 토큰이 하나라도 남은 버전을 보존. `finish_run`은 run 의 모든 읽기가 끝난 뒤에만 호출하도록 계약 명시 | `test_nested_and_parallel_reads_of_same_version_keep_protection`(Veri 반례 그대로: 중첩 후 정리 → 삭제 없음, 바깥 파일 읽기 가능 / 20 스레드 중 절반 먼저 종료 후 정리 → 보존). 변형: 버전당 공유 pin 으로 되돌리면 실패 |
| **H2-R2** `git ls-files` 실패가 빈 작업 트리 검사 성공으로 | process substitution 안의 실패가 전달되지 않음 | `scripts/secret-scan.sh` | 목록을 임시 파일에 먼저 만들고 `git ls-files` 종료 코드를 직접 확인(실패 시 exit 2), 성공한 목록만 순회 | `test_file_listing_failure_is_not_treated_as_pass`(rev-parse 성공·ls-files 만 exit 42 인 git 래퍼 → exit 2). 변형: process substitution 으로 되돌리면 실패 |
| **M1-R2** 닫힌 연결의 잠금 객체가 유효로 인정 | `_require_lock`이 `held`·`key`만 확인 | `src/lake_io/lock.py` (`assert_held`), `src/lake_io/local.py` (`_require_lock`, `publish`, `cleanup`) | `PartitionLock.assert_held()`: 연결 상태와 서버 `pg_locks`(현재 백엔드·키·granted)로 실제 보유 확인, 실패 시 `LockLostError`. 저장소는 서버 확인 수단(`assert_held`)이 없는 객체를 거부하고, 게시 시작·포인터 교체 직전, 정리 시작·각 삭제 직전에 확인. 포인터 교체 직전 실패 시 임시 포인터 삭제. 잠금 연결을 업무 코드에서 닫지 않는 계약과 fencing 한계를 문서화 | `test_closed_lock_connection_rejected_for_publish_and_cleanup`(Veri 반례: 닫힌 연결 + 다른 연결이 보유 → 게시·정리 거부, 실제 보유자는 가능), `test_lock_lost_just_before_pointer_replace_keeps_pointer`, `test_lock_object_without_server_check_rejected`. 변형: 서버 확인 제거·포인터 직전 재확인 제거 모두 탐지 |
| 6. 죽은 독자 pin 정리 3단계 이월 | Veri: 이월 가능, 조건 제시 | `docs/stage0/report.md` 한계 | 조건(나이만으로 삭제 금지, 실행 상태 대조, run 식별자 재사용 금지, tombstone 미삭제)을 기록 | — |

결과: pytest **30 passed**(전체 3회, 호스트 저장소 시험 5회 반복), 비밀값 검사 누출 0.

## 3차 검토(Veri, 커밋 11468f5) 결과
- **판정: 0단계 게이트 통과 — 1단계 착수 가능.** 높음·중간 없음.
- 낮음(비차단) 1건: 병렬 읽기 시험이 `sleep(0.3)`으로 짝수 스레드 종료를 추정 → 짝수 스레드를 `join()`으로 종료 확인하고 홀수 스레드가 아직 읽는 중인지 확인한 뒤 정리하도록 수정(반영 완료).
