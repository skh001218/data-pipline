# ALF-S5-CKPT-001 r2: 스트리밍 최초 시작과 복구에서 checkpoint와 serving 짝 판정

- 기준: 기획서 v16 8.3("체크포인트와 serving DB는 같은 실행 세대로 묶고, 한쪽만 초기화되면 스트림 시작을 거부"), 9.4(세대 시작 순서, 장부, finalize, "새 체크포인트·새 재생은 새 실행 세대"), WIRE-001 r3
- r2: 커밋이 한쪽에만 없는 경우를 정했다(§3). r1(`e922fbe5…`)은 보존한다.
- 작성: 알프, 2026-11-23. 이 판정 규칙을 정한 기존 정본은 없어서 새로 확정한다. Veri 검토 없이 알프가 확정한다.

## 1. 함께 묶이는 식별값 (identity)
`run_generation`, `query_name`(= `{이름}-{run_generation}`), `topic`, `start_offset`(관리 API로 캡처한 값), serving 스키마 OID, checkpoint marker의 세대 값.
이 값이 다음 세 곳에서 **정확히 같아야** 한다.
- 세대 manifest(불변)
- serving의 세대 marker 행
- checkpoint 디렉터리의 우리 marker 파일

## 2. 시작 의도 기록 (start intent)
- `query.start()`를 호출하기 **직전**에 serving DB에 `start_intent`(세대, query_name, 시각)를 COMMIT한다. 이 기록이 성공한 뒤에만 start를 호출한다.
- 이 기록은 지우거나 되돌리지 않는다.

## 3. 판정
| 상태 | 판정 |
|---|---|
| identity가 세 곳에서 일치하고, start_intent가 없고, Spark offsets·commits 메타데이터가 없고, serving 장부·`stream_events`가 비어 있음 | **최초 시작 허용**(2절 순서대로) |
| identity가 일치하고, start_intent가 있고, Spark 메타데이터가 있고, 장부 상태가 맞음(아래) | **복구(재시작) 허용** |
| start_intent는 있는데 Spark 메타데이터가 없음 | **HOLD**. 첫 시작 직전에 실패했는지 checkpoint를 잃었는지 구분할 수 없다. 자동 복구하지 않고, 진행하려면 **새 세대**로 시작한다 |
| identity 불일치, 세 곳 중 하나가 없거나 초기화됨, serving만 비어 있거나 checkpoint만 비어 있음 | **시작 거부(HOLD)** |
| 세대 status가 `finalized` | 새 배치 거부(9.4 기존 규칙) |

- **장부 상태가 맞음**: serving 장부에서 마지막으로 커밋된 batch_id(L)와 checkpoint commits의 마지막 batch_id(C)가 `L = C` 또는 `L = C + 1`이어야 한다.
  - `L = C + 1`은 주입 지점 2(DB 커밋 직후, checkpoint 확정 전 종료)의 정상 결과다. 재실행된 배치는 장부를 확인해 skip한다.
  - `L < C`(DB가 checkpoint보다 뒤처짐)이거나 `L > C + 1`이면 HOLD한다.
- 커밋이 없는 쪽은 **-1**로 계산한다(r2). 그러면 다음과 같다.
  - L, C 모두 없음 → 일치
  - **L = 0, C 없음 → `L = C + 1`, 복구 허용**. 첫 배치에서 주입 지점 2에 해당한다. 단, Spark offsets 로그에 batch 0이 있어야 한다. Spark는 배치를 실행하기 전에 offsets를 기록하므로, offsets 없이 L = 0이면 앞뒤가 맞지 않는다. 이 경우는 HOLD한다.
  - L 없음, C = 0 → `L < C`, HOLD

## 4. 금지
- checkpoint, serving, 토픽을 자동으로 초기화하거나 삭제하지 않는다. 한쪽만 다시 만들지 않는다. 자동 재시도도 하지 않는다.
- 새 세대로 갈 때는 새 토픽, 새 checkpoint, 새 serving 스키마를 쓴다. 이전 세대의 객체는 모두 보존한다(13.3 X4).

## 5. 시험 (합성, r6 §2.8 A)
상태마다 판정 단위 시험 1건씩 한다.
- 최초 시작 허용
- intent는 있고 메타데이터가 없음 → HOLD
- identity 불일치 → 거부
- `L = C + 1` → 복구 허용
- `L < C` → HOLD

실제 broker와 Kafka connector를 설치·기동하는 일은 13.3 자원 범위 안에서 별도로 진행한다.
