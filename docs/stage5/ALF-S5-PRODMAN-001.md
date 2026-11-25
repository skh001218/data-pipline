# ALF-S5-PRODMAN-001: producer manifest의 원본 구간 표현과 종료 기록

- 기준: 기획서 v16 4.3("모드, s, T0, t0, 대상 구간은 세대 manifest에 고정 기록", 결함 혼합 기록), 9.4(시작 오프셋 캡처, ACK 대조 별도 보고, 독립 참조 계산), WIRE-001 r4, CKPT-001 r2
- 작성: 알프, 2026-11-24. Veri 검토 없이 알프가 확정한다. JSONL 형식, 함수 인터페이스, fsync 방식은 데브의 제안을 그대로 쓴다. 이 문서는 대상 구간과 완료의 의미만 정한다.

## 1. header의 `source_range` (호출자가 명시하고, 원문 그대로 보존)
| 필드 | 내용 |
|---|---|
| `source_file_id` | 원본 컨테이너 SHA-256 전체 |
| `bronze_run_id` | 읽은 활성 bronze run(예: `stage1-oct-full-001`) |
| `dataset` | `bronze_real` |
| `partitions` | `[{partition, version, rows}]`. 읽은 정확한 버전이다 |
| `input_fingerprint` | 기존 canonical input fingerprint 함수(PR #58/#60)로 계산한 값. 정렬한 `[dataset, partition, version, 상대경로, 파일 sha256]` 목록의 해시다. 새 방식을 만들지 않는다 |
| `time_range_original_us` | `[start_inclusive, end_exclusive]`. 원래 이벤트 시각 기준 |
| `order` | 고정 문자열 `"original_us,source_event_id"`. 전송 순서는 이 두 값의 오름차순이다 |
| `selected_count` | 구간에 속한 원본 이벤트 수. 주입한 결함과 재전송은 넣지 않는다 |
| `selected_ids_sha256` | 선택한 `source_event_id`를 오름차순으로 줄바꿈으로 연결한 UTF-8 문자열의 SHA-256 |

- 검사(fail closed): `t0_us`는 선택한 이벤트 중 최소 `original_us`와 같아야 한다. `partitions`는 `time_range`가 걸치는 모든 날짜 파티션과 같아야 한다.
- header의 나머지 필드는 데브의 제안을 그대로 쓴다: version, run_generation, topic, partition, start_offset, mode=interval, T0_us, t0_us, num, den. 여기에 결함 설정 `fault_config`(seed와 비율, 결함이 없으면 빈 객체)를 호출자가 명시해 넣는다.

## 2. 기록 레코드
- `attempt`: `seq`, `event_id`(원문을 해석할 수 없는 malformed 주입이면 null), `fault_kind`(`none`, `resend`, `delay`, `future`, `malformed` 중 하나, 호출자가 지정)
- `ack`: `seq`, `topic`, `partition`, `offset`
- `error`: `seq`, `error_type`, `ack_state=unknown`, `phase`(선택)
- 모든 레코드는 append → flush → fsync가 끝난 뒤에 callback이 반환된다. 데브 제안을 그대로 쓴다.

## 3. 종료와 완료의 의미
- `end` 레코드: producer가 정상이든 실패든 종료된 것을 확인한 뒤, 호출자가 Admin API로 캡처한 `end_offset_exclusive`, 캡처한 주체, 캡처 시각(`_us`)을 기록한다.
- `close` 레코드(선택): `attempts`, `acks`, `errors`, `unacked` 건수와 사실을 나타내는 상태 하나만 쓴다. 상태 값은 `all_acked` 또는 `has_unacked_or_errors`다.
- **manifest는 성공이나 합격을 선언하지 않는다.** `end`나 `close`가 있어도 전체 PASS, ACK 유실 원인, 복구 완료라는 뜻이 아니다. 판정은 9.4의 독립 참조 계산(검사기)만 한다. ACK 대조 결과는 9.4대로 따로 보고한다.
- 오류나 ACK가 없는 상태는 그대로 남긴다. 사후에 고치거나 지우지 않는다.
- `end`가 없는 manifest(프로세스 중단 등)는 **미완료**다. 같은 manifest에 이어서 쓰지 않고, 재개하지 않는다. 진행하려면 새 세대로 시작한다(CKPT-001 r2와 같은 원칙).
- manifest 파일은 새로 배타 생성만 한다. 기존 파일을 채택하거나 지우거나 이어서 쓰지 않는다. 데브 제안대로다.
