# Spark·Airflow·Kafka 상세 설계 (원문 9장)

> v17 분리본. 기획서 v16.1(`docs/history/plan-v16.1.md`) 570~792행을 **문구 그대로** 옮겼다. 본문의 장·절 번호(예: 9.4)는 원문 번호이며, 위치는 `docs/plan.md`의 문서 지도를 본다.

## 9. 각 기술의 상세 설계

### 9.1 Spark 결함 주입 사본 (v7: 증강 대체)
- **목적:** 정제 규칙의 정밀도·재현율을 정답이 있는 데이터로 측정한다. 규모 확대용 복제는 하지 않으며, 중복 결함 주입만큼만 행 수가 늘 수 있다.
- **입력 범위:** bronze_real 중 지정한 날짜(제안: 10월 중 1~2일, 15장 결정). 해당 날짜 파티션 전체를 복사한다.
- **실행 식별:** `fault_batch_id = hash(코드 버전, 결함 설정, seed, 입력 manifest fingerprint)`. 입력 fingerprint는 대상 bronze_real 파티션 파일들의 해시 목록 해시다.
  - **형식 (v10):** 소문자 SHA-256 hex 64자(`^[0-9a-f]{64}$`). 데이터셋 이름 생성·검증은 1단계부터 이 형식만 받는다.
  - **계산 (v10, 구현은 4단계):** `sha256(utf8(canonical_json({"schema": 1, "code_version": <git 커밋 SHA-1 hex 40자, 작업 트리가 깨끗할 때만>, "fault_config": <결함 설정 객체>, "seed": <정수>, "input_fingerprint": <hex 64>})))`. `input_fingerprint = sha256(utf8(canonical_json(목록)))`, 목록은 대상 각 파티션 게시 manifest의 `[dataset, partition, version, 파일 상대경로, 파일 sha256]` 행을 정렬한 것. canonical_json = 키 정렬, 구분자 `,`·`:`(공백 없음), UTF-8(`ensure_ascii=False`), 실수 금지(설정 값은 정수·문자열·불리언·목록·객체만).
- **결함 대상 선택:** 행마다 `hash(seed, source_event_id)`로 결함 여부와 유형을 정한다. 분산 처리 순서와 무관하게 같은 결과가 나온다(F-04).
- **결함 주입:** 한 행에는 결함 1종만 넣는다. 유형은 다음과 같다.
  - ID 재전송(같은 `source_event_id` 행을 한 번 더 추가)
  - 필수값 결측
  - 시각 형식 손상
  - 미래 시각
  - 음수 가격
  - **저장 순서 섞기**(값은 그대로, 파일 내 순서만 변경)
- **비교 기준:** 결함 전 데이터는 같은 날짜의 bronze_real 자체다. 별도 clean 사본을 만들지 않는다.
- **출력:** 모든 산출물은 `fault_test__<fault_batch_id>__` 접두 데이터셋에만 둔다: `…__bronze`, `…__silver`, `…__quarantine`, `…__tmp`, `…__eval`(manifest와 평가 결과). 모두 `data_origin = fault_test`.
- **실행 모드와 쓰기 차단** (V7-M3)
  - 정제는 하나의 공통 함수로 쓰고, 실행 모드 `real` / `fault_test`를 반드시 인자로 받는다(기본값 없음).
  - **저장소 쓰기 정책 (v10):** `LocalBackend`는 생성 시 쓰기 정책을 필수로 받고(기본값 없음), staging·publish·cleanup 모두 이 정책으로 데이터셋 이름을 검사한다. 정책은 실행 객체에 고정되어 실행 중 바꿀 수 없다.
    - `real`: real 고정 허용 목록(6.3)에만 쓴다. fault 이름은 거부.
    - `fault_test(batch)`: 그 batch로 생성한 5개 이름(`fault_test__<batch>__{bronze,silver,quarantine,tmp,eval}`)과 정확히 일치할 때만 쓴다. real 이름·다른 batch 이름은 거부.
    - `maintenance`: **cleanup만** 허용(staging·publish 거부). 대상은 real 허용 목록과 형식이 유효한 fault 이름. `weekly_maintenance` 전용.
    - 읽기(`reading`)는 정책과 무관하게 레지스트리에 있는 이름만 허용한다(fault 모드는 입력 bronze_real을 읽는다).
    - 이 정책은 **저장소 쓰기 권한**이며 `data_origin`과 다른 개념이다. 재생(replay) 파이프라인은 `real` 정책으로 `bronze_stream`에 쓰고, 행의 `data_origin`은 `replay`다. replay 전용 쓰기 정책은 두지 않는다.
  - `fault_test` 모드는 출력 데이터셋 이름이 현재 batch로 생성한 5개 이름(아래 저장소 쓰기 정책) 중 하나와 **정확히 일치**하지 않으면 시작을 거부한다(접두 검사 아님). `silver_events`, real quarantine, `ops.session_index`, 공유 차원, DW에는 쓰지 않는다. `fault_eval` DAG에는 DW 접속 정보를 주지 않는다.
  - DW 적재기는 게시된 `silver_events` 버전만 입력으로 받고, 입력에 `data_origin ≠ real` 행이 1건이라도 있으면 실패한다. 적재 중 origin 값을 real로 덮어쓰지 않는다.
  - 순서 섞기 불변성 평가는 `fault_test__<fault_batch_id>__eval` 데이터셋의 staging 영역 또는 메모리에서 정제 결과와 마트 계산을 비교한다. DW를 거치지 않는다.
- **필수 음성 시험:** fault 경로를 real 적재기에 넘기면 거부되는지, `fault_eval` 실행 전후로 real silver·`session_index`·DW가 바뀌지 않는지(파일 manifest·테이블 체크섬 비교) 확인한다.
- **정답 고정:** 작은 고정 fixture(수천 행 수준, 제안)로 결함별 기대 처리 결과를 먼저 확정한 뒤 날짜 단위로 실행한다.

### 9.2 Spark 성능 실험
- 비교: CSV 직접 vs Parquet, 파티션·셔플 설정, **입력 기간 1일 / 7일 / 1개월 / 여러 달**(real 데이터, 상한은 측정 후), 작은 파일 병합 효과, 로컬 vs 서버리스 Spark.
- **기록 조건(L 반영):** 코드·이미지 버전, 입력 크기, 자원 설정, 콜드/웜 캐시 여부, 실행 순서, 실패 여부, 반복 횟수와 분산(최소·중앙값·최대).

### 9.3 Airflow 설계와 검증 후 게시 (H6·H-E·H-G·V3-H2 반영)
- DAG: `monthly_split`, `daily_batch`(4.2), `weekly_maintenance`(파일 병합, 보존 기간이 지난 lake 버전·결함 주입 사본·세대 토픽·후보 스키마 삭제(8.5 잠금 사용), 품질 리포트).
- **게시 방식: 변경 범위 병합**(전체 누적본 재생성은 사용하지 않음). 팩트(`fct_sessions`, `fct_orders`, `fct_order_items`)는 `session_start_date`, `fct_events`는 `event_date`로 파티션한다.

**테이블별 교체 계약** — 후보 행과 **삭제 대상 키 목록**(`cand_{run_id}.replace_keys(table_name, key)`)을 따로 만든다. 게시할 때는 삭제 대상 키에 해당하는 게시본 행을 지우고 후보 행을 넣는다. 삭제 대상 키는 후보 행이 없어도 기록되므로, 재계산 결과 행이 사라져야 하는 경우(예: 주문이 격리돼 `fct_orders` 행이 없어짐)도 처리된다.

| 테이블 | 후보 내용 | 삭제 대상 키 |
|---|---|---|
| `fct_sessions`, `fct_orders`, `fct_order_items` | affected_sessions의 전체 재계산 결과 | session_key (affected_sessions 전체) |
| `fct_events` | D 파티션 전체 | event_date = D |
| `dim_user` | affected_users(이전 ∪ 새)의 누적 속성 | user_id |
| `dim_product`, `dim_product_attr_combo` | affected_products(이전 ∪ 새)의 누적 상태 | product_id / attr_combo_sk |
| 일별 집계 마트(`mart_daily_kpi`, `mart_funnel_reach`, `mart_funnel_ordered` — 날짜 그레인을 가진 마트) | affected_dates 각 날짜의 **전체 집계**. “게시본 − 삭제 대상 + 후보” 합성 뷰에서 계산 | 날짜 |
| **기간 전체 마트**: `mart_cart_abandonment`, `mart_category_performance`, `mart_cohort_retention`, `mart_rfm`, `mart_time_pattern` | **증분 갱신하지 않음.** 날짜 그레인이 없거나(기간 전체 집계), 다른 세션의 후속 구매·추적 기간 성숙·관측 종료 시각에 따라 결과가 바뀌므로, 적재 범위의 backfill이 끝난 뒤(그리고 과거 날짜를 재처리한 뒤) `rebuild_period_marts` 태스크로 **전체를 다시 빌드**한다. observation_end는 그 시점의 적재 범위로 고정한다 | 전체 교체 |
| `ops.session_index` | affected_sessions의 새 상태 | session_key |

- 테스트는 후보 단독 검사와 함께 합성 뷰(게시본 − 삭제 대상 + 후보)에 대해 고유성·관계 무결성·마트 합계 대조를 한다.
- PostgreSQL 게시: 위 표에서 기간 전체 마트를 제외한 전체를 `daily_batch`의 **하나의 게시 트랜잭션**에서 처리한다. `rebuild_period_marts`는 별도 태스크로, 자체 후보 빌드 → 테스트 → 전체 교체 트랜잭션을 가진다. 실패하면 롤백되어 직전 게시본과 이전 `session_index`가 유지된다.
- BigQuery 게시(7단계): 같은 계약을 다중 문 트랜잭션으로 수행한다. 사용할 방식과 제약은 착수 시 공식 문서로 확인한다.
- 직전 게시본 복구: 게시 전에 삭제 대상 행을 `prev_{run_id}`에 복사해 보존 기간(3단계에서 확정) 동안 유지한다.
- live 차원·팩트는 검증 전에 수정하지 않는다. 과거 날짜를 다시 처리하면 그 날짜부터 이후 날짜를 순서대로 다시 실행한다.
- 필수 시험: 같은 시작일의 세션 A·B 중 A만 재계산할 때 B 보존(팩트와 **같은 날짜·카테고리의 퍼널 마트 모두**에서 B의 기여 보존), 재계산으로 주문이 사라지는 경우, 세션 전체가 사라지는 경우(4.4), 격리 전환, 상태 전이만 있는 세션.
- `mart_cart_abandonment` 시험: 과거 세션 A의 cart가 이후 세션 B의 구매로 후속 구매가 되는 경우, 재빌드 전후 결과 비교.
- 품질 게이트: 필수값 결측률, 행 수 급변, 세션 귀속 중복, 세션 인덱스 일치, dbt 테스트.

### 9.4 Kafka 스트리밍 설계 (H3·H4·H-A~H-D·V3-H3·V3-H4 반영)

**구성**
- **실행 세대마다 전용 토픽** `shop.events.replay.{run_generation}`을 새로 만든다(V7-H1). 이전 세대 메시지와 섞이지 않으므로 같은 원본 구간을 다른 세대에서 다시 재생해도 원본 ID 재사용이 충돌하지 않는다. 키 = 세션 키. **정확성 시험은 파티션 1개**, 처리량 시험만 여러 파티션.
  - 세대 시작 순서: 토픽 생성(이미 있으면 시작 거부) → 관리 API로 시작 오프셋 캡처·세대 manifest 기록 → sink 시작 → 재생기 시작. consumer는 이 토픽만 구독한다.
  - 메시지에 `run_generation`을 넣고, sink는 자기 세대와 다른 값을 만나면 배치를 실패시키고 시험을 중단한다(설정 오류 방어).
  - 세대가 끝나고 serving 결과를 내보낸 뒤에는 `weekly_maintenance`가 보존 기간(제안 7일)이 지난 세대 토픽을 삭제한다.
- 토픽 타임스탬프 방식은 **broker 기록 시각**(`message.timestamp.type=LogAppendTime`)으로 설정한다. 이 값을 **수신 시각**으로 정의한다. 레코드와 함께 Kafka에 영구 저장되므로 재처리 때도 같은 값이 나온다(벽시계를 다시 읽지 않음).
- 재생기는 트랜잭션을 쓰지 않는 producer로 보내며 `enable.idempotence=true`를 켠다. 그래서 정확성 시험 토픽의 오프셋은 빈틈없이 이어진다고 가정하고, 시작할 때 이를 확인한다. 빈틈이 발견되면 시험을 중단한다.
- 메시지: `event_id`(= 원본 `source_event_id`), `run_generation`, 4.3 규칙으로 변환한 이벤트 시각, 원래 이벤트 시각, `sent_at`, 재생 배치 ID. 의도적 재전송은 같은 이벤트 ID.
- 같은 query에는 writer가 하나만 동작한다(진행 행 잠금으로 강제). `query_name`은 `{이름}-{run_generation}`. 새 체크포인트·새 재생은 새 실행 세대로 시작하고, serving 테이블도 세대별로 분리한다.

**정확성 판정 범위** (V3-M4 반영)
- 기준은 **캡처한 Kafka 오프셋 구간** `[start_offset, end_offset_exclusive)`이다. `start_offset`은 세대 전용 토픽을 만든 직후 producer 시작 전에 캡처한 시작 오프셋, `end_offset_exclusive`는 재생기 종료 후 조회한 log end offset(다음에 쓸 오프셋)이다.
- 이 구간의 모든 레코드가 정확히 한 분류에 속해야 한다.
- 재생기 manifest(전송 시도, ack, ack된 `(partition, offset)`)는 **따로 대조**한다. ack된 오프셋은 모두 구간 안에 있어야 한다. 구간 안에 있지만 ack가 기록되지 않은 레코드는 `stored_without_ack` 건수로 보고한다. producer 측 ack 유실 원인 분석은 이번 장애 모델 밖이다.

**수신 레코드 분류** (레코드 키 = `(topic, partition, offset)`)

배치 시작 시점의 확정 경계 `F_prev`를 **배치 전체에 동일하게** 적용한다. 레코드는 오프셋 순서로 다음 고정 순서에 따라 분류한다.
1. `malformed`: 파싱 실패
2. `future`: 이벤트 시각 > 수신 시각(LogAppendTime) + 허용 오차(제안 5분)
3. `duplicate`: 같은 이벤트 ID가 이미 수용됨(이전 배치 또는 같은 배치의 더 앞 오프셋)
4. `late`: 이벤트가 속한 1분 창의 종료 시각 ≤ `F_prev`
5. `accepted`: 나머지

재생 이벤트는 현재 시각으로 이동한 데이터이므로 7.1의 원본 관측 기간 검사(2019-10~2020-04)를 적용하지 않는다.

**stage 쓰기** (V3-M2 반영)
- Spark executor들은 배치 레코드를 `stage_batch`에 쓴다. 기본 키는 `(query_name, batch_id, topic, partition, offset)`이고, `INSERT … ON CONFLICT DO NOTHING`으로 써서 task 재시도로 같은 레코드가 여러 번 와도 한 행만 남는다.
- 드라이버는 같은 배치 DataFrame에서 파티션별 `(min offset, max offset, count)`를 따로 계산한다. 최종 트랜잭션은 다음 세 가지를 확인한다. 하나라도 어긋나면 커밋하지 않고 예외로 배치를 실패시킨다.
  - stage 행 수 = count
  - stage 오프셋 범위 = 드라이버가 계산한 오프셋 범위
  - min offset = 장부의 직전 max + 1(세대 첫 배치는 `start_offset`)
- 원문은 bronze_stream(오프셋·수신 시각 포함)에 별도로 보존한다.

**sink 트랜잭션** (드라이버가 실행하는 하나의 최종 DB 트랜잭션)
```
진행 행 잠금(SELECT … FOR UPDATE)
→ 장부에 (query_name, batch_id) 있으면 종료(skip)
→ status = finalized 이면 예외(종료된 세대는 새 배치를 받지 않음)
→ stage 범위 확인(위)
→ F_prev 읽기
→ stage 레코드를 F_prev로 분류해 received_records에 기록
→ accepted를 stream_events에 삽입(이벤트 ID 기본 키)
→ 이번 배치 accepted가 속한 모든 창 재집계 → stream_metrics upsert (키: window_start, metric, dim)
→ accepted가 1건 이상이면 max_event_time = max(이전 값, 이번 accepted 최대 시각)
→ max_event_time이 있으면 F_new = max(F_prev, max_event_time − H), 없으면 F_new = F_prev   (H 제안 10분)
→ 창 종료 ≤ F_new인 창에 finalized 표시
→ 장부에 (query_name, batch_id, 커밋 순번, 파티션별 오프셋 범위, empty 여부, F_prev, F_new) 기록
→ 커밋. 실패 시 예외를 삼키지 않고 Spark에 전달
```
- 확정 창 불변: 트랜잭션 시작 시 이미 확정된 창은 바뀌지 않는다. accepted는 정의상 창 종료 > `F_prev`이기 때문이다. 이번 배치에서 새로 닫히는 창은 이번 배치 기여분까지 집계한 뒤 확정한다.
- **빈 배치·accepted 0건**: 장부에 `empty = true`(또는 accepted 0)로 기록한다. 경계·지표는 바꾸지 않는다.

**종료(finalize)** (V3-H3·V3-M3 반영)
1. 재생기를 멈춘다. 이후 `end_offset_exclusive`를 캡처해 장부에 기록한다.
2. 스트림이 장부 기준으로 `[start_offset, end_offset_exclusive)`를 빈틈·겹침 없이 처리했는지 확인한다. 아니면 `not_ready`로 대기한다.
3. 스트리밍 query를 정지한다.
4. 진행 행 잠금을 잡고 한 트랜잭션에서 다음을 처리한다.
   - accepted가 1건 이상이면 `F = max(F, 마지막 accepted 최대 시각이 속한 창의 종료 시각)`으로 올린다. 0건이면 F를 그대로 둔다.
   - 지표가 있는 모든 창을 확정한다.
   - `status = finalized`로 바꾼다.
5. finalize를 다시 실행하면 아무것도 바꾸지 않는다(`already`).
6. `finalized` 세대에 새 배치가 오면 처리를 거부한다(예외). 이미 커밋한 배치를 다시 호출하면 장부 확인으로 skip한다. 새 재생은 **새 실행 세대**로 시작한다.

**Spark 내장 워터마크**: `withWatermark`는 별도 실습 과제로 두고, 임계보다 늦은 데이터의 실제 처리 결과를 실험으로 기록한다. 운영 지표 경로에는 쓰지 않는다. [7]

**세대 분리 필수 시험**: 같은 원본 구간을 서로 다른 두 세대에서 재생했을 때, 두 번째 세대가 자기 세대 메시지만 읽고 모두 정상 분류(accepted 등)하는지 확인한다. 다른 세대의 `run_generation` 메시지를 일부러 넣으면 sink가 중단하는지도 확인한다. 논리 검산(`sim/generation_isolation_check.py`, 순수 Python): v7 방식(공유 토픽을 처음부터 읽음)에서는 두 번째 세대 레코드가 모두 duplicate로 분류되는 반례를 재현했고, 세대 전용 토픽에서는 모두 accepted, 다른 세대 메시지 혼입 시 배치 실패를 확인했다. Kafka 통합 실행 결과는 아니다.

**장애 모델과 주입 지점**
1. 마이크로배치 처리 중(DB 커밋 전) 종료. stage 일부만 쓰인 상태와 task 재시도 중복 포함
2. DB 커밋 직후, 체크포인트 확정 전 종료
3. Kafka 브로커 재시작
4. (범위 밖) 체크포인트 디렉터리 유실: 복구 절차만 문서화(새 실행 세대로 재시작)
5. (범위 밖) Kafka 보존 기간 초과: 보존 기간을 실험 시간보다 길게 설정
6. (범위 밖) producer ack 유실 원인 분석: `stored_without_ack` 보고만 함

**합격 판정: 독립 참조 계산** (H-C·V3-M1 반영)
- 참조 계산은 구현의 분류 결과를 쓰지 않는다. 다음 입력 사실만 쓴다.
  - bronze_stream 원문(오프셋, LogAppendTime 포함)
  - 장부의 배치별 오프셋 범위와 커밋 순번
  - **검사기가 sink와 별도로 캡처한** `start_offset`·`end_offset_exclusive`(Kafka 관리 API로 직접 조회한 값. 장부 값을 그대로 쓰지 않는다)
- 입력 전체성 검사(V4-M1): 원문 오프셋 집합, `received_records` 키 집합, 장부 범위의 합집합이 각각 캡처 구간 `[start, end)`와 **정확히 같아야** 한다(누락·초과·겹침 0).
- 저장 payload 검사: `stream_events`의 각 행(이벤트 ID, 이벤트 시각, 카테고리, 대표 수신 레코드 오프셋)이 원문 해당 오프셋의 값과 같아야 한다.
- 참조 계산은 같은 규칙을 별도 코드로 다시 적용해 다음 값을 계산한다.
  - 레코드별 분류
  - 수용 이벤트 ID 집합
  - 창 집계
  - 배치별 경계와 최종 경계
  - 확정 창 집합
- 합격 조건(주입 지점 1~3 각각 3회 이상, 제안값)
  - 레코드별 분류가 참조와 일치하고, 캡처 구간의 모든 레코드가 정확히 한 분류에 속함
  - 수용 이벤트 ID 집합과 창 집계가 참조와 일치(중복 0)
  - 배치별 `(F_prev, F_new)`, **최종 경계**, **확정 창 집합**이 참조와 정확히 일치
  - 커밋 순번대로 본 오프셋 범위에 틈·겹침이 없음
  - 한 번 확정된 창의 값이 이후 바뀌지 않음(배치마다 확정 창 스냅샷 비교)
  - `status = finalized`, finalize 후 새 배치 거부 확인
- 고정 기대값 fixture(사람이 기대 결과를 직접 적은 작은 사례)를 무작위 시험과 별도로 둔다. 그래서 구현과 참조가 같은 규칙을 함께 잘못 이해한 경우도 일부 잡는다.
- 기대 집합을 “manifest − late ID”처럼 이벤트 ID 차감으로 만들지 않는다.

**논리 검산 결과 (2026-11-18, 순수 Python 모델 `sim/stream_sink_sim_v6.py`, `sim/mutation_check_v6.py`)**

모델 범위: 파티션 1개, `start_offset`은 sink와 검사기 모두 인자로 받는다(V5-M1). 무작위 시험 harness `run()`은 리스트 인덱스가 아니라 **실제 레코드 오프셋**으로 배치 범위와 종료값을 만들고, 무작위 스트림의 절반은 비영(非零) 시작 오프셋을 쓴다. 변형 탐지 시험은 시작 0 스트림을 쓴다. 모델의 stage 검사는 문서와 같다(행 수, 오프셋 min/max, 장부 직전 max + 1 연속성).

- 고정 기대값 fixture **25종 모두 통과**: v6에서 비영 시작 4종([10,11) 정상, [10,12) 정상, 빈 구간 [10,10) 정상, 비영 시작에서 첫 배치가 11부터면 거부) 추가. 이하 v5까지의 21종은 v4의 12종 + stage 앞부분 누락 거부, 중간 누락 거부, 범위 밖 여분 행 거부, 첫 배치 시작 오프셋 불일치 거부, 이전 배치와 겹침 거부, 정상 연속 배치 커밋, 같은 배치 재호출 skip, 검사기의 원문 꼬리 누락 탐지, 검사기의 수용 payload 훼손 탐지.
- 무작위 스트림 500개(절반 비영 시작) 실패 0개. 분류 합계 accepted 134,217 / duplicate 10,815 / late 10,423 / future 3,238 / malformed 3,322.
- 결함 변형 탐지(각 100개 스트림). “검사기”는 독립 참조 계산 대조, “실행 계약”은 재시도 harness의 assertion·sink 자체 거부·finalize 불가로 탐지한 것이다.

| 변형 | 검사기 | 실행 계약 | 합계 |
|---|---|---|---|
| 최대 시각까지만 종료 | 100 | 0 | 100 |
| late 우선 | 100 | 0 | 100 |
| 장부 확인 제거 | 0 | 100 | 100 |
| 경계 과대 전진 | 100 | 0 | 100 |
| 벽시계로 수신 시각 재생성 | 93 | 0 | 93 (고정 fixture를 변형에 직접 적용하면 탐지, 정상 구현 오탐 없음) |
| stage 범위 검사 제거 + task 일부 유실 | 0 | 100 | 100 |
| 수용 payload 훼손 | 100 | 0 | 100 |
| 종료 후 입력 수용 | 별도 probe로 탐지 | | 정상 구현 오탐 없음 |

- 한계: 실제 Spark·Kafka·PostgreSQL 통합 실행 결과가 아니다. v3·v4 검산 파일은 이력으로 보존한다.

<details><summary>v4 검산 결과(이력)</summary>

- 고정 기대값 fixture 12종 모두 통과
  - 다섯 분류
  - 배치 경계 F = 400
  - 빈 배치에서 경계 불변
  - 범위 미완료 시 finalize 거부
  - 최종 경계 = 마지막 창 끝
  - finalize 후 새 배치 거부와 기존 배치 skip
  - 빈 토픽
  - accepted 0건
  - stage 누락 시 커밋 거부
  - 벽시계가 달라도 분류 동일
- 무작위 스트림 500개에서 실패 0개. 시험에는 빈 배치, task 재시도 stage 중복, 커밋 전·후 장애, 재처리마다 다른 벽시계를 포함했다. 분류 합계는 accepted 134,238 / duplicate 10,864 / late 10,361 / future 3,231 / malformed 3,325건이다.
- 결함 변형 탐지(각 100개 스트림)
  - 최대 시각까지만 종료: 100
  - late 우선: 100
  - 장부 확인 제거: 100
  - 경계 과대 전진: 100
  - stage 키 없는 추가: 100 (정정: 사전 stage 범위 검사 작동의 근거가 아니라 최종 지표 오염의 사후 탐지였다)
  - 벽시계로 수신 시각 재생성: 93. 나머지 7개는 시각 변화가 분류를 바꾸지 않은 사례다. (정정: v4 당시 “결정적 fixture로 탐지”라는 설명은 부정확했다. fixture를 변형 구현에 직접 적용하지 않았으며, v5에서 그 검사를 추가했다.)
  - 종료 후 입력 수용: 탐지(정상 구현 오탐 없음)
- 한계: 실제 Spark 배치 구성·Kafka·PostgreSQL 트랜잭션 격리를 실행한 결과가 아니다. 5단계에서 같은 검사기를 실제 구성에 적용한다. v3 검산 파일(`sim/stream_sink_sim.py`, `sim/mutation_check.py`)은 이력으로 보존한다.

</details>

### 9.5 단계별 smoke test (F-18)
1~3단계를 Spark 없이 진행할 수 있도록, 각 기술의 smoke test는 **그 기술을 착수하는 단계의 시작**에 둔다.

| 단계 | smoke test |
|---|---|
| 0 | Docker, Python 가상환경, PostgreSQL 접속, 8.5 저장소 계약 시험(권한, raw 쓰기 거부, 작성 중단, 동시 읽기, 작성자 잠금, 정리 보호) |
| 2 | dbt(postgres) 샘플 모델 빌드·테스트 |
| 3 | Airflow에서 Python 태스크 1개 실행, `catchup`·`depends_on_past` 동작 확인 |
| 4 | CSV 샘플 → 로컬 lake → Spark 읽기·Parquet 쓰기, Airflow에서 Spark 작업 제출 |
| 5 | 재생기 → Kafka → Structured Streaming → PostgreSQL 최종 트랜잭션 1회 |
| 7 | dbt(bigquery), 서버리스 Spark 배치 1개, Terraform plan |

버전 호환표·lock 파일 자체는 0단계에서 전체 항목의 **후보 버전**을 정하고, 각 단계 smoke test 통과 시 확정한다.
