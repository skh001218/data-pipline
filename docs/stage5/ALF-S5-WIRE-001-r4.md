# ALF-S5-WIRE-001 r4: 재생 메시지 wire 형식과 malformed·세대 판정 순서

- 기준: 기획서 v16 4.3, 6.1, 9.4(메시지 목록·수신 레코드 분류·세대 분리), 13.3, METRICS-A1 r2(category 키), DIM-001 r2(결측 해석)
- r4: §6a 물리 partition 이름(2026-11-23 답변을 편입)과 §7 재생 시각 정수 계산·Kafka key를 추가했다. r3(`3ba60563…`)은 보존한다.
- r3: §6 bronze_stream 원문 보존을 추가했다. r2(`49ed24be…`)는 보존한다.
- r2: 내부 시간 단위를 정하는 §5를 추가했다. r1(`03234d81…`)은 보존한다.
- 작성: 알프, 2026-11-23. 9.4는 메시지에 들어갈 항목만 나열하고 JSON 키 이름과 타입을 정하지 않았다. 이 문서가 그것을 확정한다. Veri 검토 없이 알프가 확정한다.

## 1. Kafka 레코드
- topic: `shop.events.replay.{run_generation}`, 파티션 1개(정확성 시험)
- key: UTF-8 문자열 `"<user_id>|<user_session>"`(session_key). 저장만 하고 분류에는 쓰지 않는다.
- value: UTF-8 JSON **객체 1개**
- timestamp: LogAppendTime(밀리초) → `kafka_ts`(timestamptz, 수신 시각)

## 2. value JSON 스키마 (키는 정확히 이 9개)
| 키 | 타입·형식 | 의미 |
|---|---|---|
| `event_id` | 문자열, `^[0-9a-f]{64}$` | 원본 `source_event_id` |
| `run_generation` | 비어 있지 않은 문자열 | 실행 세대. topic 접미사와 같아야 함 |
| `event_ts` | 문자열, `YYYY-MM-DDTHH:MM:SS.ffffffZ`(UTC, 마이크로초 6자리 고정) | 4.3 규칙으로 변환한 재생 이벤트 시각. future·late·1분 창은 이 값을 기준으로 한다 |
| `original_event_ts` | 문자열, bronze 원문 `event_time` 그대로(`YYYY-MM-DD HH:MM:SS UTC`) | 원래 이벤트 시각, 출처 보존용 |
| `sent_at` | 문자열, `event_ts`와 같은 형식 | 재생기의 송신 시각 |
| `replay_batch_id` | 비어 있지 않은 문자열 | 재생 배치 ID |
| `event_type` | 문자열, `view`·`cart`·`remove_from_cart`·`purchase` 중 하나 | 장바구니·구매 수 지표용 |
| `category_id` | 문자열 또는 `null` | 인기 카테고리 지표의 키(METRICS-A1 r2). 원문이 결측(NULL, 빈 값, 공백만)이면 `null`(DIM r2) |
| `price` | 문자열 또는 `null` | 원문 그대로. 지표에는 쓰지 않고 보존만 한다 |

- 정규화 열 대응: `eid` = event_id, `t` = event_ts, `cat` = category_id, `gen` = run_generation, `kafka_ts` = LogAppendTime, `bad` = malformed 여부. 나머지 키는 원문 보존 열에 넣는다.
- 지표에서 category_id가 `null`이면 `'__missing_category_id__'`로 집계한다.

## 3. 판정 순서 (레코드마다)
1. **원문 보존**: 판정과 무관하게 `(topic, partition, offset)`, key·value 바이트, kafka_ts를 그대로 `bronze_stream`·`received_records`에 남긴다.
2. **topic 세대 확인(배치 수준)**: 레코드의 topic이 sink 자기 세대의 topic과 다르면 **배치를 실패시키고 시험을 중단**한다. 이것이 1차 세대 방어이며, JSON을 해석할 수 없는 레코드도 이 검사로 보호된다.
3. **세대 필드 확인**: value가 JSON 객체이고 `run_generation`이 문자열로 읽히면, 그 값이 자기 세대와 다를 때 **배치를 실패시키고 중단**한다. 다른 필드가 잘못돼 있어도 이 검사를 malformed 판정보다 먼저 한다. 다른 세대 메시지는 데이터 오류가 아니라 설정 오류이기 때문이다.
4. **malformed**: 아래 중 하나에 해당하면 `malformed`로 분류한다. 배치는 계속하고, 이 레코드는 topic 세대(2단계에서 이미 확인함)에 속한 것으로 본다.
   - UTF-8이 아님, JSON 파싱 실패, 최상위가 객체가 아님
   - 키 집합이 2절의 9개와 정확히 같지 않음(빠졌거나 추가됨)
   - `run_generation`이 없거나 문자열이 아님
   - 타입이나 형식이 2절과 다름(시각 형식, event_id 형식, event_type 허용값 포함)
5. 이후 기존 순서대로 future → duplicate → late → accepted로 분류한다(9.4).

## 4. 시험 (r6 §2.8 A, 합성, 13.3 범위)
- 고정 fixture에 다음 사례를 넣는다.
  - 정상 메시지
  - malformed 레코드: JSON이 아닌 바이트, 키 누락, 시각 형식 오류 각 1건
  - 정상 JSON인데 다른 `run_generation`인 레코드 1건 → 배치 실패·중단
- topic 불일치 사례는 13.3의 "세대 혼입 시 중단 시험 1건"으로 대신한다(필드 혼입과 topic 혼입 중 하나만 해도 된다. 필드 혼입을 우선한다).

## 5. 내부 시간 단위 (r2)
- **normalized 열과 sink 내부 계산의 시각은 모두 UTC epoch 정수 마이크로초(`int`, 이름에 `_us`)로 다룬다.** 대상은 `t`, `kafka_ts`, `F`, `window_start`, `window_end`다. datetime 객체로 계산하지 않는다(시간대 처리와 Spark/Arrow 변환에서 생길 오차를 피하기 위해서다).
- 변환은 정확해야 한다.
  - `event_ts`(마이크로초 6자리) → `_us`: 문자열을 정수로 정확히 파싱한다. float를 거치지 않는다.
  - LogAppendTime(ms) → `kafka_ts_us = ms × 1000`
  - 마이크로초를 초로 잘라내는 변환은 **판정 경로 어디에도 두지 않는다.**
- 기간 상수는 마이크로초 정수로 명시한다.
  - `WINDOW_US = 60_000_000`
  - `FUTURE_TOLERANCE_US = 300_000_000`(5분)
  - 기존 `HORIZON_US = 600_000_000`
- 판정식
  - future: `t_us > kafka_ts_us + FUTURE_TOLERANCE_US`
  - `window_start_us = (t_us // WINDOW_US) * WINDOW_US`, `window_end_us = window_start_us + WINDOW_US`
  - late: `window_end_us <= F_prev_us`
- 기존 초 단위 정수 API는 **새 버전에서 마이크로초로 바꾼다**(앞으로만 적용). 호환이 필요한 곳에는 `*_seconds` 입력을 받아 `× 1_000_000`으로 정확히 올려 주는 얇은 어댑터만 둔다. 마이크로초를 초로 낮추는 어댑터는 두지 않는다.
- 기존 시험 fixture(초 단위)는 × 1_000_000으로 바꿔 넣고, **분류·창 집계·경계 결과가 바꾸기 전과 같은지** 확인한다. 이미 동결된 산출물과 받은 증거는 소급해서 고치지 않는다.
- PG 저장: `timestamptz`(마이크로초 정밀도)로 정확히 변환해 저장한다. 경계 `F`처럼 계산에 다시 쓰는 값은 `bigint`(`_us`) 열을 함께 둔다. 어느 쪽으로 할지는 데브가 정하되, 반올림이나 잘라내기가 없어야 한다.

## 6. bronze_stream 원문 보존 (r3)
- **파티션 키**: `run_generation={기대 세대}/batch_id={batch_id}/kafka_partition={p}`. 하나의 파티션은 한 번 게시되면 **바뀌지 않는다.** 마이크로배치마다 같은 세대의 포인터 하나를 덮어쓰는 방식은 쓰지 않는다. 그렇게 하면 이전 배치의 원문을 잃는다.
  - `run_generation`은 실행 중인 query가 **기대하는 세대**다. 세대가 다른 레코드도 이 파티션에 보존한다. 레코드의 실제 topic과 payload는 원문 필드에 그대로 남는다.
- **행 필드(필수)**
  - `topic`, `kafka_partition`, `offset`
  - `key_bytes`, `value_bytes`: 이진. null key와 빈 바이트를 구분한다.
  - `log_append_time_ms`, `kafka_ts_us`
  - `data_origin = 'replay'`
  - `query_name`, `batch_id`, `run_generation`(기대값)
- **원문 먼저 보존**: 배치마다 파싱, 세대 판정, 분류보다 **먼저** 원문 파티션을 기존 `lake_io` 공개 staging/publish와 PartitionLock으로 게시한다. 게시에 실패하면 배치를 실패로 처리하고 Spark에 예외를 그대로 전달한다. DB 트랜잭션 COMMIT은 원문 게시가 성공한 뒤에만 한다. 세대 불일치로 배치가 실패해도 원문 파티션은 증거로 남긴다.
- **같은 배치를 다시 호출할 때**(checkpoint 재처리): 같은 키의 파티션이 이미 활성 상태면 다시 게시하지 않고 **동등성을 확인한 뒤 재사용**한다. 다음이 모두 같아야 한다.
  - offset 집합
  - offset별 `key_bytes`와 `value_bytes`의 SHA-256
  - `log_append_time_ms`

  하나라도 다르면 배치를 실패시키고 HOLD한다. 덮어쓰거나 버전을 교체하지 않는다.
- `received_records`의 바이트는 손실 없이 저장한다. BYTEA를 직접 쓰거나, JSONB base64와 generated BYTEA를 함께 쓰는 등 방식은 데브가 정한다. 왕복 동등성 시험 1건으로 확인한다.
- 시험은 임시 fixture lake와 합성 데이터만으로 한다(r6 §2.8 A). 실제 Kafka 재생 입력(bronze_real)을 쓰는 실행은 실데이터 실행 결정 범위다.

## 6a. bronze_stream 물리 partition 이름 (r4, 기존 답변 편입)
- `rg={run_generation}.b={batch_id}.kp={kafka_partition}`. 기존 lake `_check_name`은 완화하지 않는다.
- `run_generation`은 `^[A-Za-z0-9_-]+$`만 허용하고, 세대를 만들 때 검사한다(fail closed).
- `batch_id`와 `kafka_partition`은 0 이상의 10진 정수이고 앞자리 0을 붙이지 않는다.
- 논리 키는 행 필드와 영수증에 보존한다.

## 7. 재생 시각 정수 계산과 Kafka key (r4)
- 입력은 호출자가 명시한다. `T0_us`, `t0_us`, `original_us`(원문 초 × 1,000,000), 배속 `s = num/den`(양의 정수 두 개). 기본값은 두지 않는다.
- `replay_event_us = T0_us + floor((original_us − t0_us) × den / num)`. 정수 연산만 쓰고 float는 쓰지 않는다.
  - **나머지는 버린다(floor).** 이렇게 하면 원래 순서가 유지되고(같은 시각은 같게 남는다), 변환 시각이 정확한 값보다 늦어지지 않는다. 그래서 정상 이벤트가 future로 분류되지 않는다.
  - 전송 일정도 같은 함수로 계산한다(4.3).
  - `original_us < t0_us`이면 거부한다. 구간 밖이기 때문이다.
- `event_ts`는 `replay_event_us`를 §2 형식으로 표현한 값이다. `original_event_ts`는 원문 문자열을 그대로 보낸다.
- Kafka key: 기존 정규화 단계에서 만든 canonical `session_key` 문자열을 **UTF-8 바이트 그대로** 쓴다. 재생 모듈에서 user_id와 user_session으로 다시 조합하거나 정규화하지 않는다. 빈 key나 null key는 거부한다.
