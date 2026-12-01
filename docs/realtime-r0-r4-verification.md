# 실시간 R0–R4 로컬 검증 결과

기획 v21, 기준 커밋 `bd54f1f`, 격리 Compose 프로젝트 `elp-rt-78ef44`. 운영 DB·Slack·클라우드 자원은 사용하지 않았다. 실행 방법은 [로컬 실시간 경로](../realtime/README.md), 개별 가능성 실험은 [R0 기록](realtime-r0.md)을 참조한다.

아래는 초기 R0–R4 검증 기록이다. 첫 잠정값 조기 게시를 적용한 후의 지연과 복구 실측은 [R4 지연 개선](realtime-r4-latency.md)에 별도로 기록했다.

| 단계 | 결과 |
|---|---|
| R0 | 브로커 전달, Registry 호환성, ClickHouse 멱등 조회 및 Flink 체크포인트 복원 후 Iceberg 5건(중복·누락 0)을 실험했다. |
| R1 / AC-R01 | Fluent Bit 4.2.3의 확인 응답 서비스를 중지하고 Kafka 오프셋이 그대로임을 확인했다. 저장된 미전달 청크가 있는 상태에서 Fluent Bit를 `SIGKILL`한 뒤 재시작했다. 실제 REES46 로그는 장애 전 32/32줄, 복구 후 32/32줄, 총 Kafka 오프셋 `[267, 331)`이었다. 원문 바이트 일치, 누락·중복 0건. |
| R2 / AC-R02–03 | 실제 `shop.events-value` 스키마의 기본값 있는 필드 추가가 승인됐고 필수 `event_id` 삭제는 HTTP 409였다. 기존 와이어 메시지를 호환 스키마로 읽어 기본값을 확인했다. `malformed`와 `future` 두 레코드의 원문·위치·사유가 Kafka와 Iceberg DLQ에서 일치했다. 수정된 원문을 두 번 넣었을 때 최초만 정형 토픽에 남았다. |
| R3 / AC-R04–05 | 실행별 실제 REES46 32건과 결함 fixture 11건에서 오라클과 Flink 분류가 일치했다. 매 실행 `accepted` 39건, `duplicate`·`late`·`future`·`malformed` 각 1건. 닫힌 테스트 구간의 마트 4종, 6행을 리비전·시각·결과까지 비교했다. |
| R4 / AC-R06 | ① 외부 쓰기 직전 ② ClickHouse·Redis 쓰기 후 해당 체크포인트 전 ③ 체크포인트 완료 통지 후에 실패를 주입했다. Flink REST 오류 기록과 실제 재가동을 확인했고, 세 결과가 모두 무장애 기준과 일치했다. Redis 캐시가 ClickHouse의 원본 행과 일치하고 이전 창·리비전을 제공하지 않는 것도 확인했다. |
| R4 / AC-R09 | 현재 시각으로 넣은 1분 창 단일 이벤트가 ClickHouse에서 조회되기까지 **83,652ms**였다. R4는 지연 기록을 요구하며, 이 값은 제안 목표 10초보다 길다. Slack 지연이나 운영 p95가 아니므로 목표 달성을 주장하지 않는다. |

`.venv/bin/python -m pytest -q tests/test_realtime_*.py tests/test_stream_replay.py tests/test_stream_reference.py`는 **147개 통과**했다. Maven `package`, Compose `config -q`, `git diff --check`도 통과했다.

기존 Stage 5 전 범위를 별도로 실행하자 실패 24건과 설정 오류 166건이 나왔다. 깨끗한 `bd54f1f` 아카이브에서도 **동일한 실패·오류 노드 ID**가 나왔다(변경 전 568개 통과, 현재 신규 시험 포함 623개 통과). 예를 들어 기존 fixture가 다른 Hermes 프로필 경로를 요구한다. R0–R4 범위 밖의 레거시 시험 파일·다른 프로필은 수정하지 않았다. Spark 서비스는 이 실행에서 다시 가동하지 않았다.

통합 검증 중 발견한 오류와 조치: KRaft 볼륨 쓰기 권한을 맞추고 충돌 포트를 분리했다. Fluent Bit 4.0.0의 backlog `SIGSEGV`는 4.2.3에서 기존 청크를 보존한 채 재시험했다. Flink 제출 UID를 TaskManager와 통일하고 Jackson 의존성을 정렬했다. 반복 제출에서 발생한 Hadoop 클래스 로더/메타스페이스 문제는 Hadoop·Iceberg를 Flink 서비스 클래스패스에 두고 세 장애 시험을 재실행해 해결했다. R5의 정제 이벤트 적재·일 배치 확정, R6의 Slack 서빙, 실제 Slack 운영 알림은 수행하지 않았다.
