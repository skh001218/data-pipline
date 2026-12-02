# 실시간 경로 (R단계)

> 정본 v21. 2026-12-01에 새로 추가했다(D-15). 용어는 `glossary.md`를 따른다. 전체 그림은 `docs/plan.md`.
> 실시간 경로: **앱 로그 → 수집기 → Kafka(+Schema Registry) → Flink(워터마크·체크포인트) → 실시간 저장소(ClickHouse·Redis) → Slack 조회**. 깨진 이벤트는 DLQ로 보낸다. 같은 로그를 Iceberg(bronze)에도 쌓아 다음 날 배치가 확정 숫자를 다시 계산한다.
> 실시간 마트는 **정해진 목록**이다. Slack에서는 조회만 한다. LLM이 실시간 마트를 만드는 기능은 추후 항목이다(D-16).

## 1. 목적과 범위

- 클릭, 조회, 장바구니, 구매 같은 사용자 행동 로그를 생기는 즉시 받아 1분·5분 단위 지표를 **초 단위 지연**으로 보여 준다.
- 실시간 숫자는 **잠정값**이다. 같은 로그를 bronze(Iceberg)에 쌓고, 다음 날 배치가 다시 계산한 **확정값**으로 바꾼다.
- Slack에서 실시간 마트를 자연어 조회로 본다. 응답에는 잠정·확정 표시와 데이터 기준 시각이 붙는다.

**가설 (검증 대상)**
- H-R1. 워터마크와 체크포인트로 장애가 나도 실시간 마트의 중복·누락이 0이다.
- H-R2. 허용 지연 안에 들어온 이벤트로 만든 실시간 값은 같은 구간의 배치 확정값과 같다. 차이는 허용 지연보다 늦게 온 이벤트로만 설명된다.
- H-R3. Schema Registry 호환성 규칙과 DLQ로, 형식이 바뀌거나 깨진 이벤트가 와도 파이프라인이 멈추지 않고 버리는 이벤트도 0이다.

## 2. 현실적인 한계

- **원본은 정적 파일이다.** REES46 로그를 재생기로 원래 시각 순서대로 다시 내보내 실시간을 흉내 낸다. 이벤트 시각은 재생 시각으로 옮기고 원래 시각을 함께 남긴다. 데모에서 이 사실을 밝힌다.
- **REES46에는 `view`, `cart`, `remove_from_cart`, `purchase`만 있다.** "결제 시도" 같은 이벤트는 없다. 없는 이벤트는 만들지 않는다.
- **이벤트 ID가 원본에 없다.** 재생기가 결정적 ID(`source_event_id`, 원본 파일 SHA와 레코드 번호로 계산)를 붙인다. 중복 제거는 이 ID로 한다.
- **실시간 값은 잠정값이다.** 허용 지연보다 늦게 온 이벤트는 실시간 마트에 반영되지 않는다. 배치 확정에서 반영된다.
- **상시 서비스가 많다.** Kafka, Schema Registry, Flink, ClickHouse, Redis, 수집기가 계속 돈다. 장비 크기는 설계 범위를 줄이는 이유로 쓰지 않는다(D-17). 실행할 때 자원 안전 규칙(plan.md 운영 원칙)은 지킨다.
- **Flink는 이 프로젝트에서 새로 쓴다.** 완료된 5단계의 Spark Structured Streaming 결과는 비교 기준으로 남긴다.
- **클라우드 관리형 Flink와 Schema Registry는 기능 범위를 착수 전에 확인해야 한다**(`cloud.md`, U-07).
- 지연 목표, 워터마크, 허용 지연, 체크포인트 주기, 확정 시각은 모두 **제안값**이다(§11). R단계에서 측정해 정한다.

## 3. 흐름

```
재생기 (REES46 → 원래 시각 순서, 배속 조절, source_event_id 부여)
   │ 앱 로그 파일 (JSON Lines)
   ▼
수집기: Fluent Bit (파일 tail, 위치 저장)
   ▼
Kafka  shop.events.raw   (원문 JSON, 보존 7일)
   ▼
Flink 작업 rt_events
   ├─ 파싱·스키마 검사 ── 실패 ──▶ Kafka shop.events.dlq (원문 + 사유) ──▶ bronze.shop_events_dlq
   ├─ 중복 제거(source_event_id), 보강(파생 필드), 개인정보 해시
   ├─▶ Kafka shop.events (Avro, Schema Registry)
   ├─▶ Iceberg bronze.shop_events (정확히 한 번, 체크포인트 때 커밋)  ──▶ 다음 날 배치 확정
   └─ 이벤트 시각 창 집계(워터마크) ──▶ ClickHouse rt.* (실시간 마트)
                                     └▶ Redis rt:latest:* (최신값)
   ▼
서빙: 실시간 지표 목록 → Slack 자연어 조회 (serving-slack.md)
```

## 4. 구성 요소와 역할

| 구성 요소 | 선택 | 역할 | 비고 |
|---|---|---|---|
| 로그 발생 | 재생기(완료된 5단계 재사용) → 앱 로그 파일 | 초 단위로 계속 쌓이는 앱 로그를 흉내 낸다 | 파일 기록 방식으로 바꾼다 |
| 수집기 | **Fluent Bit** | 로그 파일을 읽어 Kafka로 바로 보낸다. 읽은 위치를 저장해 재시작해도 이어서 읽는다 | 최소 한 번 전달. 중복은 Flink가 ID로 없앤다 |
| 수집기(선택) | Debezium(Kafka Connect) | 운영 DB 변경을 Kafka로 보낸다. 실시간 보강이나 배치 CDC 대체에 쓸 수 있다 | 1차 범위 밖. 도입 여부는 U-08 |
| 중앙 파이프 | **Kafka** | 이벤트를 순서대로 7일(제안값) 보관하고 여러 소비자(Flink 작업, 재처리 도구)에게 나눠 준다 | 키 = 사용자 키. 파티션 수는 데브가 정한다 |
| 형식 관리 | **Schema Registry** | `shop.events`의 형식(Avro)을 버전으로 관리한다. 호환성 규칙: BACKWARD(제안값) | 원문 토픽 `shop.events.raw`는 JSON이다. Flink가 검사해 정형 토픽으로 옮긴다 |
| 스트림 처리 | **Flink** | 파싱, 검사, 중복 제거, 보강, 창 집계 | Flink SQL/DataStream 선택은 데브 |
| 늦은 데이터·장애 | **워터마크 / 체크포인트** | 늦은 데이터를 얼마나 기다릴지 정한다. 장애가 나도 중복·누락 없이 이어서 처리한다 | §6 |
| 실시간 저장소 | **ClickHouse** | 창 집계 결과(실시간 마트)를 저장하고 Slack 조회에 답한다 | 멱등 적재(§6.3) |
| 최신값 저장소 | **Redis** | 지표별 최신 창 값, 최근 상위 상품을 저장한다. Slack 빠른 응답에 쓴다 | 사라져도 ClickHouse에서 다시 채울 수 있는 캐시다 |
| DLQ | Kafka `shop.events.dlq` + Iceberg `bronze.shop_events_dlq` | 깨진 이벤트를 버리지 않고 사유와 함께 모은다. 고친 뒤 재처리한다 | §7 |
| 레이크 적재 | **Iceberg** `bronze.shop_events` | 같은 로그를 레이크에 쌓는다. 배치 경로의 bronze와 같은 카탈로그를 쓴다 | 다음 날 배치가 확정값을 다시 계산한다(§9) |

## 5. 이벤트 형식

**원문 (`shop.events.raw`, JSON 한 줄)**: 재생기가 쓰는 앱 로그 한 줄.

**정형 (`shop.events`, Avro v1, 제안)**
| 필드 | 타입 | 설명 |
|---|---|---|
| `event_id` | string | `source_event_id`. 중복 제거 키 |
| `event_ts` | timestamp(ms, UTC) | 재생 시각으로 옮긴 이벤트 시각. 워터마크 기준 |
| `original_event_ts` | timestamp(ms, UTC) | 원본 시각 |
| `event_type` | enum | view, cart, remove_from_cart, purchase |
| `user_key` | string | 사용자 ID 해시(원 ID는 보내지 않음) |
| `session_key` | string | 세션 해시 |
| `product_id`, `category_id` | long | 원본 값 |
| `category_top` | string, null | `category_code` 첫 토큰(보강) |
| `brand` | string, null | 원본 값 |
| `price` | decimal(12,2) | 원본 값 |
| `price_band` | string | 가격 구간(보강) |
| `data_origin` | string | `replay` |
| `received_at` | timestamp(ms, UTC) | Kafka 수신 시각 |

- 필드 추가는 기본값이 있으면 허용한다(BACKWARD). 필수 필드 삭제와 타입 변경은 Registry가 거부한다.
- 보강은 이벤트 자체 필드로 만드는 파생값만 한다. 운영 DB 차원(상품 마스터 등)을 실시간으로 붙이는 보강은 Debezium이 필요하므로 추후 항목이다(U-08).

## 6. 처리 규칙

### 6.1 검사와 분류 (순서 고정)
| 순서 | 분류 | 조건 | 처리 |
|---|---|---|---|
| 1 | `malformed` | JSON 파싱 실패, 필수 필드 없음, 타입·enum 위반 | DLQ |
| 2 | `future` | `event_ts` > `received_at` + 5분(제안값) | DLQ |
| 3 | `duplicate` | 같은 `event_id`를 이미 받음(상태 보존 24시간, 제안값) | 버리고 개수만 센다. 처음 받은 같은 이벤트가 이미 bronze에 있다 |
| 4 | `late` | 워터마크 + 허용 지연이 지난 창에 속함. **창마다 따로 판단한다(D-29)**: 1분·5분 창 중 닫힌 창에만 `late`, 열린 창에는 `accepted` | 닫힌 창의 실시간 마트에는 넣지 않고 창별 개수를 센다. bronze에는 한 번 넣는다 → 배치 확정에서 반영 |
| 5 | `accepted` | 나머지 | 창 집계, 정형 토픽, bronze |

- 이 분류 순서는 완료된 5단계 설계(`docs/stage5/`)와 같다. 그때는 직접 만든 확정 경계를 썼고, 이번에는 Flink 내장 워터마크를 쓴다.

### 6.2 워터마크와 창
- **창별 판단 (D-29)**: 늦었는지는 창마다 따로 본다. 예: 10:01:30 구매가 10:04:10에 도착하면 1분 창 `[10:01, 10:02)`는 이미 닫혀(10:02 + 허용 지연 2분) 1분 마트에서는 `late`로 빠지고, 5분 창 `[10:00, 10:05)`는 열려 있어 5분 마트에는 들어간다.
- 이벤트 시각(`event_ts`) 기준으로 집계한다. 처리 시각 기준 집계는 쓰지 않는다.
- 워터마크: 지금까지 본 가장 늦은 `event_ts` − 30초(순서 어긋남 허용, 제안값).
- 허용 지연: 2분(제안값). 창이 닫힌 뒤 2분 안에 온 이벤트는 그 창 결과를 고쳐 다시 쓴다. 그보다 늦으면 `late`.
- 소스 파티션 일부가 조용하면 워터마크가 멈출 수 있다. 유휴 파티션 처리(idle timeout)를 켠다.

### 6.3 체크포인트와 정확히 한 번
- 체크포인트 주기: 1분(제안값). Kafka 읽기 위치와 집계 상태를 함께 저장한다.
- Iceberg 쓰기는 체크포인트 때 커밋한다(정확히 한 번).
- ClickHouse 쓰기는 **멱등**으로 한다. 키 = (지표, 창 시작, 차원 값). 같은 키를 다시 쓰면 덮어쓴다(예: 버전 열이 있는 교체 엔진). 그래서 재시작으로 같은 창을 다시 써도 결과가 같다.
- Redis는 마지막 값만 두는 캐시다. 장애 뒤에는 ClickHouse에서 다시 채운다.
- **장애 시험 지점**(완료된 5단계와 같은 방식): ① 체크포인트 전 작업 종료 ② 저장소 쓰기 후 체크포인트 전 종료 ③ 체크포인트 직후 종료. 각 지점에서 재시작한 결과가 장애 없는 실행 결과와 같아야 한다.

## 7. DLQ

- DLQ 레코드에는 원문 바이트, 원래 토픽·파티션·오프셋, 분류(`malformed`/`future`), 사유, 처음 받은 시각을 담는다.
- Kafka DLQ 토픽은 7일 보관한다. 같은 내용은 `bronze.shop_events_dlq`에 영구 보관한다.
- **재처리 도구**: 사람이 원인을 고친 뒤(예: 스키마 버전 추가) DLQ 레코드를 `shop.events.raw`에 다시 넣는다. `event_id`가 같으므로 이미 받은 이벤트면 중복으로 걸러진다. 재처리 결과(되살린 수, 여전히 실패한 수)를 기록한다.
- DLQ 비율이 임계값(제안값 1%)을 넘으면 Slack 운영 채널로 알린다.

## 8. 실시간 마트 (정해진 목록)

| 실시간 마트 | 창 | 차원 | 저장 | 설명 |
|---|---|---|---|---|
| `rt.events_1m` | 1분 고정 창 | `event_type` | ClickHouse | 1분 이벤트 수 |
| `rt.revenue_1m` | 1분 고정 창 | `category_top` | ClickHouse | 1분 구매 수, 근사 구매액(price 합계) |
| `rt.active_users_5m` | 5분 고정 창 | 없음 | ClickHouse | 5분 활성 사용자 수(고유 `user_key`, 정확 계산) |
| `rt.top_products_5m` | 5분 고정 창 | 없음 | ClickHouse + Redis | 5분 **구매 건수** 상위 상품 10개(D-30, 동점이면 `product_id` 오름차순) |

- 모든 행에 `window_start`, `window_end`, `status`(`provisional` / `final`), `updated_at`, `job_version`을 둔다.
- 목록을 바꾸려면 기획 변경과 데브 개발이 필요하다. LLM이 새 실시간 마트를 만드는 기능은 추후 항목이다.

## 9. 배치와 합류 (잠정 → 확정)

- 하루가 끝나고 허용 지연과 여유 시간이 지나면(제안값: D+1 01:00 UTC) 배치 DAG `batch_daily_close`가 날짜 D를 확정한다.
  1. `bronze.shop_events`에서 날짜 D 이벤트를 읽어 silver에 넣는다.
  2. 실시간 마트와 **같은 정의**의 확정값을 gold에서 계산한다(같은 창, 같은 차원).
  3. 실시간 마트(잠정)와 확정값을 대조해 **차이 보고서**를 남긴다. 차이는 `late` 개수로 설명돼야 한다. 설명되지 않는 차이가 있으면 알리고 원인을 기록한다.
  4. ClickHouse의 날짜 D 행을 확정값으로 바꾸고 `status = final`로 표시한다(멱등).
- Slack 응답은 오늘(잠정)과 지난날(확정)을 구분해 보여 준다.

## 10. 보안과 예외 처리
| 상황 | 처리 |
|---|---|
| 개인정보 | 사용자 ID·세션은 Flink에서 해시한다. 원 ID는 bronze 원문에만 있고 접근을 제한한다. ClickHouse·Redis·Slack에는 해시나 집계만 둔다 |
| 비밀값 | 접속 정보는 이름으로만 참조한다. 로그·PR·Slack에 출력 금지 |
| 네트워크 | 로컬 서비스는 loopback에만 바인딩한다. 공개 포트 0 |
| 형식 변경 | Registry가 호환성 위반 스키마 등록을 거부한다. 호환 안 되는 이벤트는 DLQ로 간다. 파이프라인은 멈추지 않는다 |
| Flink 작업 실패 | 마지막 체크포인트에서 다시 시작한다. 재시작 횟수 상한을 넘으면 알린다 |
| 저장소 쓰기 실패 | 체크포인트를 완료하지 않고 다시 시도한다. 멱등 쓰기라 중복이 생기지 않는다 |
| Kafka 보관 기간 초과 위험 | 소비 지연(lag)이 보관 기간의 절반(제안값)을 넘으면 알린다 |
| 실시간 조회 | 읽기 전용 계정, 쿼리 시간 제한 10초, 결과 상한 1,000행(제안값) |

## 11. 제안값 (측정 후 확정, U-09)
| 항목 | 제안값 | 확정 방법 |
|---|---|---|
| 지연 목표(이벤트 발생 → Slack 조회 가능) | 10초 이하(p95) | R3·R4 측정 |
| 워터마크 순서 어긋남 허용 | 30초 | 재생 데이터의 실제 어긋남 분포 측정 |
| 허용 지연 | 2분 | `late` 비율 측정 |
| 체크포인트 주기 | 1분 | 복구 시간과 부하 측정 |
| 중복 제거 상태 보존 | 24시간 | 재처리·재전송 간격 측정 |
| Kafka 보관 | 7일 | 그대로 시작 |
| 확정 시각 | D+1 01:00 UTC | `late` 도착 분포 측정 |
| DLQ 알림 | 1% | 그대로 시작 |

## 12. 시험 방법과 정답지

- 입력: REES46 일부 날짜를 재생기로 배속 재생한다. 같은 입력에 결함(깨진 JSON, 필수값 누락, 미래 시각, 중복, 늦은 이벤트, 순서 섞기)을 정해진 비율로 섞은 시험 입력도 만든다.
- **정답지(오라클)**: 재생 목록(manifest)에서 Flink와 **따로** 계산한 기대값.
  - 분류별 이벤트 ID 집합(accepted, duplicate, late, future, malformed)
  - 창별 집계값
  - 기대 집합을 "전체 − late"처럼 차감으로 만들지 않고, 분류 규칙을 독립적으로 적용해 만든다(5단계와 같은 원칙).
- 같은 입력으로 완료된 5단계 Spark 결과와 대조할 수 있는 부분(1분 창 이벤트 수)은 대조해 기록한다.

## 13. 수용 조건
| ID | 기능 | 수용 조건 |
|---|---|---|
| AC-R01 | 수집 | 재생기가 쓴 줄 수 = `shop.events.raw` 레코드 수(중복 허용, 누락 0). 수집기를 재시작해도 누락 0 |
| AC-R02 | 형식 관리 | 호환 스키마 변경(기본값 있는 필드 추가)은 처리가 이어진다. 비호환 변경은 Registry가 거부한다 |
| AC-R03 | DLQ | 깨진 이벤트가 모두 DLQ에 사유와 함께 있다(버린 이벤트 0). 재처리 뒤 중복 0 |
| AC-R04 | 분류 | 분류별 이벤트 ID 집합이 정답지와 같다. `late`·`accepted`는 창(1분·5분)별로 대조한다(D-29) |
| AC-R05 | 창 집계 | 실시간 마트 값이 정답지의 창별 기대값과 같다(허용 지연 안 이벤트 기준) |
| AC-R06 | 장애 복구 | 장애 지점 ①②③ 각각에서 재시작 결과 = 장애 없는 결과. 중복·누락 0 |
| AC-R07 | 레이크 적재 | `bronze.shop_events`의 이벤트 ID 집합 = 정답지의 accepted ∪ late 집합이고, 각 ID는 한 번만 있다(정확히 한 번). malformed·future는 `bronze.shop_events_dlq`에 있다 |
| AC-R08 | 배치 확정 | 확정값 = 같은 정의의 배치 계산값. 실시간과의 차이는 `late`로 모두 설명된다 |
| AC-R09 | 지연 | 이벤트 발생 → 조회 가능 지연을 기록한다. 목표 §11 |
| AC-R10 | Slack 조회 | 실시간 마트 조회 결과 = ClickHouse 직접 조회. 잠정·확정 표시와 기준 시각이 보인다. 목록 밖 요청은 거부한다 |

## 14. 단계 R0~R6

| 단계 | 내용 | 통과 조건 | 실패 시 |
|---|---|---|---|
| R0 가능성 실험 | ① Fluent Bit → Kafka 전달과 재시작 ② Flink 체크포인트 + Iceberg 쓰기(정확히 한 번) ③ Flink → ClickHouse 멱등 쓰기 ④ Schema Registry 호환성 규칙 | 각 판정(가능 / 조건부 / 불가능)과 근거 기록 | 대안 도구로 바꿔 다시 실험한다(예: Kafka Connect 싱크). 대안도 안 되면 보고한다 |
| R1 로그 발생·수집 | 재생기 → 앱 로그 파일, Fluent Bit → `shop.events.raw` | AC-R01 | 누락이 0이 될 때까지 진행하지 않는다 |
| R2 형식·DLQ | Schema Registry, 정형 토픽, DLQ, 재처리 도구 | AC-R02, AC-R03 | 호환성 규칙을 조정하고 기록한다 |
| R3 스트림 처리 | 분류, 중복 제거, 보강, 워터마크, 창 집계 | AC-R04, AC-R05 | 정답지와 다르면 원인을 고치기 전에 진행하지 않는다 |
| R4 저장·장애 복구 | ClickHouse·Redis 쓰기, 체크포인트, 장애 지점 ①②③ | AC-R06, AC-R09 | 멱등 쓰기 방식을 바꿔 다시 시험한다 |
| R5 레이크 합류 | Iceberg 적재, `batch_daily_close` 확정, 차이 보고서 | AC-R07, AC-R08, AC-B14 | 확정 시각과 허용 지연을 조정한다 |
| R6 Slack 조회 | 실시간 지표 목록 등록, 자연어 조회, 잠정·확정 표시 | AC-R10 | 원인을 고칠 때까지 진행하지 않는다. 실패 원인을 기록한다 |

### 14.1 단계별 출발점과 진행 상황 (2026-12-01)

> 요약 상태(① 개발 ② 격리 시험 ③ 실제 환경 검증)는 `docs/plan.md` §4를 따른다(D-31). 아래는 세부 기록이다.

완료된 5단계(Kafka + Spark Structured Streaming)의 코드와 시험 방식이 출발점이다. 엔진은 Flink로 바꾸지만 분류 규칙, 독립 오라클, 장애 지점 시험은 그대로 쓴다. 데브 결과는 `elp-dev-operations/controller-v2/v21/<단계>/`에 있고 main에는 아직 병합되지 않았다.

| 단계 | 출발점: main에 있는 코드·결과 | 데브 v21 진행 결과 | 남은 것 |
|---|---|---|---|
| R0 | 5단계 Kafka 실행 경험(`scripts/run_s5_*`) | 부분: Fluent Bit 4.0 → Kafka 4.0 재시작·SIGKILL 후 누락·중복 0(조건부), Flink 1.20 → ClickHouse 25.3 멱등 쓰기(조건부), Schema Registry 7.9 호환성 검사(가능). **Flink → Iceberg 정확히 한 번은 커넥터가 없어 미실행** | Iceberg Flink 커넥터 확보와 실험 |
| R1 | `stream_replay.py`, `stream_schedule.py`, `stream_selection.py`(재생기), `identity.py`(결정적 ID) | AC-R01 통과: REES46 24행을 4배속 재생 → 앱 로그 → Fluent Bit → `shop.events.raw`. 수집기 정지·재시작 포함 누락·중복 0, 독립 오라클 대조 | 데이터 범위 확대 |
| R2 | `stream_wire.py`(형식 검사), malformed 분류 | AC-R02·03 통과: Avro v1→v2(기본값 필드 추가) 처리, 비호환 3종 HTTP 409 거부, 깨진 이벤트 5건 DLQ → 수정 재처리 복구, 반복 재전송 6건 중복 처리, 버린 이벤트 0 | 데이터 범위 확대 |
| R3 | `stream_batch.py`·`stream_reference.py`(분류 순서, 1분 창 집계, 독립 참조 계산) | **격리 시험 통과(2026-12-02, 개발봇)**: AC-R04(D-29 혼합 창 ID 집합)·AC-R05(D-30 구매 건수 순위·동점 순서)를 Flink 실행으로 오라클과 대조. 이전 기준 시험(데브)도 통과 | D-29·D-30 반영 후보 main 반영 |
| R4 | `stream_checkpoint*.py`, `stream_store.py`(장부·멱등 sink), `scripts/run_s5_stream_recovery_001.py`(장애 지점 ①②③) | **AC-R06 격리 시험 통과(개발봇)**: 세 장애 지점 재시작 결과 = 장애 없는 결과 | AC-R09 지연 기록 |
| R5 | `stream_bronze.py`·`stream_raw.py`(원문 선보존) | **AC-R07·08 격리 시험 통과(개발봇 후보)**: Iceberg bronze ID·원문 일치, DLQ, 배치 확정·late 차이 보고 = 오라클 | main 반영 |
| R6 | 보존 브랜치 #139(지표 목록·차트), #140(조회 확인 규칙) | 개발 중(개발봇) | AC-R10, D-25(메뉴 없음) 정합 확인 |

- R5에는 배치 B5가 필요하다. R6은 서빙 연결(`serving-slack.md`)을 L6과 함께 쓴다.
- 실제 장시간 실행과 Slack 실행은 별도 운영 승인 뒤에 한다.

**중단 기준**
- R1·R3·R4에서 누락이나 중복이 한 번이라도 나오면 다음 단계로 가지 않는다.
- 정답지와 다른 창 집계를 "대부분 맞음"으로 통과시키지 않는다.

## 15. 기술 구성 (로컬)

| 역할 | 선택 | 비고 |
|---|---|---|
| 수집기 | Fluent Bit | 파일 위치 저장 기능 사용 |
| 메시지 | Apache Kafka(KRaft, 단일 브로커로 시작) | 완료된 5단계 경험 재사용 |
| 형식 관리 | Schema Registry(Confluent 호환 API) | 구현체(Confluent, Apicurio 등)와 라이선스는 데브가 확인해 고른다. 클라우드 관리형이 Avro·Protobuf만 지원하는 것으로 보여(2026-12 검색, Preview) Avro를 쓴다 |
| 스트림 처리 | Apache Flink | 버전·API는 데브가 고정 |
| 실시간 저장소 | ClickHouse | |
| 최신값 | Redis | |
| 레이크 | Iceberg(배치와 같은 로컬 카탈로그) | MinIO 없이 로컬 파일 시스템 |
| 실행 | Docker Compose(상시 서비스) | 실행 관리와 감시 방법은 데브가 정한다 |

## 16. 다시 쓰는 완료 결과
| 완료 결과(5단계 Kafka) | 이 경로에서 |
|---|---|
| 재생기(원래 시각 순서, 배속, 결정적 ID) | 그대로 쓰고, 출력만 앱 로그 파일로 바꾼다 |
| 분류 순서(malformed → future → duplicate → late → accepted), 독립 참조 계산 오라클 | 그대로 쓴다(§6.1, §12) |
| 장애 지점 ①②③ 복구 시험 방식, 장부 | Flink 구성에 맞게 다시 만든다 |
| Spark Structured Streaming 작업 | 실행 경로에서는 쓰지 않는다. 비교 기준으로 남긴다 |
| 세대별 토픽(`shop.events.replay.{세대}`) | 시험용으로만 쓴다. 상시 경로는 고정 토픽(`shop.events.raw` 등) |

## 17. 참고 자료
- Google Cloud Managed Service for Apache Kafka, Schema Registry(Preview, Avro·Protobuf): https://docs.cloud.google.com/managed-service-for-apache-kafka/docs/schema-registry/schema-registry-overview
- BigQuery Engine for Apache Flink(관리형 Flink, 공개 문서상 Preview·alpha 명령): https://cloud.google.com/blog/products/data-analytics/introducing-bigquery-engine-for-apache-flink
- Lakehouse 런타임 카탈로그(Iceberg REST, Flink 지원): https://docs.cloud.google.com/lakehouse/docs/about-lakehouse-catalogs
- ClickHouse Cloud on Google Cloud: https://clickhouse.com/partners/gcp
- 위 서비스 상태는 2026-12-01 검색 기준이다. 착수할 때 공식 문서로 다시 확인한다.
