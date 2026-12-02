# 배치 경로 (B단계)

> 정본 v21. 용어는 `glossary.md`를 따른다. 전체 그림은 `docs/plan.md`.
> 배치 경로는 **운영 DB → 추출 → bronze → silver → gold → (Airflow) → 품질 검사 → 서빙**이다. 기획안 A(dbt 컴파일형 증분, D-05)를 쓴다.
> gold 마트는 **확정(공식) 숫자**다. 실시간 마트(`realtime-pipeline.md`)의 잠정 숫자는 다음 날 배치가 다시 계산해 확정한다.

## 1. 목적과 범위

- 운영 DB(주문·고객·상품처럼 수정되는 테이블과 쌓이는 테이블)와 실시간 경로가 bronze에 쌓은 로그를 읽어, 10분마다 silver와 gold 마트를 증분 갱신한다(제안값, D-02).
- gold 마트의 형식은 범용 연산 6개와 선택지로 정한다(D-01). 연산으로 안 되는 마트는 LLM SQL 경로로 만든다(`nl-mart.md`).
- 품질 검사를 통과한 후보만 원자 게시하고, 실패하면 직전 게시본을 유지한다.

**가설 (검증 대상)**
- H-B1. 범용 연산 6개와 공통 선택지로 흔한 대시보드용 마트(집계, 비율, 순위, 퍼널, 리텐션, 기간 비교)를 표현할 수 있다.
- H-B2. 연산 엔진을 고정한 뒤에는 연산 범위 안의 새 마트를 **제품 코드 변경 없이** 소스 설정만으로 만들 수 있다. 단위 시험과 직접 계산값 대조(B3)로 엔진을 확인하고, L5·L6에서 제품 코드 변경이 0이었는지 기록한다.
- H-B3. 같은 데이터라면 운영 DB 경로로 만든 마트와 파일 경로로 만든 마트가 같다.
- H-B4. 10분 주기로 증분 갱신한 마트는 같은 데이터로 처음부터 한 번에 만든 마트와 같다.

## 2. 현실적인 한계

- **완전 자동이 아니다.** 어느 열이 시각인지, 주문을 무엇으로 셀지, 취소를 뺄지 같은 업무 정의는 데이터만 보고 정할 수 없다. LLM이 재질문하고 사람이 답한다. 답은 소스 설정 `definitions`에 남는다.
- **잘못된 설계도 소스 설정으로 만들어질 수 있다.** 예: 고유 사용자 수를 일별 값의 합으로 월 집계하기. 검증기가 실행 전에 막는 범위가 품질의 한계다.
- **범용 SQL은 손으로 최적화한 SQL보다 느릴 수 있다.** 완료된 3단계에서 순서 퍼널이 120초 제한에 걸린 사례가 있다.
- **운영 DB에서 읽는 방법에 따라 정확도가 달라진다.**
  - 증분 조회는 삭제를 잡지 못한다. 그래서 수정 테이블은 CDC로 읽는다.
  - "마지막 id 이후" 커서만 쓰면 늦게 커밋된 행을 놓칠 수 있다. 그래서 겹침 구간을 다시 읽고 하루 1회 전체 키를 대조한다.
  - CDC에는 DB 설정(`wal_level=logical`, 복제 슬롯)이 필요하다. 쓰지 않는 슬롯은 WAL을 붙잡아 디스크를 채울 수 있다.
- **CDC 읽기를 직접 만든다(기획안 A).** 복제 슬롯을 SQL로 읽는 작업기를 쓴다. Debezium 같은 검증된 도구보다 경계 사례(재시작, 대용량 트랜잭션, 스키마 변경)를 직접 시험해야 한다. 가장 큰 위험이라 B0에서 먼저 실험한다. Debezium으로 바꿀지는 U-08.
- **데모 운영 DB의 유입 시점과 수정은 합성이다.** 원본이 정적 파일이라 재생기와 변경 시뮬레이터로 "살아 있는 DB"를 흉내 낸다. 데모에서 이 사실을 밝힌다.
- **Online Retail II의 취소 송장은 원 주문 번호를 가리키지 않는다.** "결제 → 취소" 상태 변경은 시뮬레이터가 만든 합성 변경이다. 원본 C 송장은 별도의 음수 거래 행으로 둔다.
- 처리 시간, 갱신 주기, 정답률 기준은 모두 **제안값**이다. 착수 후 측정해서 정한다. 장비 크기는 설계 범위를 줄이는 이유로 쓰지 않는다(D-17).

## 3. 흐름

```
[최초 한 번] 소스 등록: DB 접속 비밀값 이름 + 테이블 → inspect로 관계 초안 → 사람 확인
   ▼
운영 DB (데모 PostgreSQL, 별도 컨테이너, wal_level=logical)
   │ ← 재생기(INSERT) · 변경 시뮬레이터(UPDATE/DELETE)
   ▼
추출: 배치 수집기 (Python, Airflow 태스크)
   ├─ 쌓이는 테이블(event_stream): 겹침 구간 재조회 + 키 중복 제거
   └─ 수정 테이블(entity_state, dimension): 복제 슬롯 CDC → 변경 기록
   ▼
bronze (Iceberg): 추출 원 행·변경 기록  +  실시간 경로가 쌓은 앱 로그(shop_events)
   ▼
silver (PostgreSQL `silver`): 공통 사건 테이블 · 현재 상태 테이블 · SCD2 차원
   │   ← [마트 요청] Slack 자연어 → LLM 초안 → 재질문 → 자동 검증 → 사람 승인 (nl-mart.md)
   │ 생성기: 승인된 소스 설정의 marts → dbt 모델 + 검사 + 지표 정의
   ▼
gold (PostgreSQL `gold_<source>`): 후보 스키마에서 dbt 실행 → 품질 검사 → 원자 게시
   ▼
서빙: 지표 목록 등록(MetricFlow) → Slack 자연어 조회 (serving-slack.md)
```
- Airflow DAG `batch_refresh`가 10분마다 돈다(`max_active_runs=1`). 순서: 추출 → bronze 커밋 → silver 갱신 → 영향 범위 계산 → gold 증분 갱신 → 품질 검사 → 게시.
- Airflow DAG `batch_daily_close`가 하루 1회 돈다: 전체 키 대조, 증분 결과와 전체 재계산 대조, 실시간 마트 확정(`realtime-pipeline.md` §9).
- 실시간 경로가 bronze에 쌓은 로그는 추출 단계 없이 silver로 간다. 소스 설정에서 이 테이블을 bronze 원천으로 표시하는 방법(예: `connection.kind` 값)은 데브가 B1에서 정한다.
- 파일 소스는 `connection.kind: file` 커넥터로 같은 DAG에서 처리한다.

## 4. 소스 설정

소스마다 소스 설정 파일 하나를 둔다. **데이터의 의미와 원하는 마트만** 담는다.

**작성 주체**
- 이 파일은 시스템 내부의 검증·재실행 정의다. 사용자가 직접 쓰는 필수 화면이나 절차가 아니다.
- `connection`·`tables`·`relationships`: 최초 소스 정보와 `inspect` 관계 초안을 사람이 확인해 만든다.
- `marts`·`definitions`: Slack 자연어 요청에서 LLM이 초안을 쓰고, 재질문 답과 사람 승인으로 확정된다(`nl-mart.md`). 범용 연산으로 안 되는 마트는 `op: custom`과 승인된 SQL 해시로 기록된다.
- 개발과 단위 시험에서는 사람이 직접 쓰고 고칠 수 있다.

아래는 승인 뒤 저장되는 모습의 예시다. 비밀값은 이름으로만 참조하고, 실행 환경(로컬/클라우드)은 실행 옵션으로 고른다.

```yaml
contract_version: 2
source_id: shop_demo
connection:
  kind: postgres                 # 1차는 postgres만. file 커넥터는 kind: file
  secret_ref: SHOP_DEMO_RO_DSN   # 읽기 전용 계정. 값은 비밀 저장소에만
  read_from: replica_or_cdc      # 운영 기본 서버에 무거운 쿼리 금지
tables:
  app_events:
    role: event_stream           # 쌓이기만 하는 로그
    key: event_id
    time: created_at
    capture: incremental         # 겹침 구간 재조회 + 키 중복 제거
    overlap_minutes: 15          # 제안값
    mapping: { actor_id: user_id, action: event_type, object_id: product_id, session_key: user_session }
    pii: { user_id: hash }
  orders:
    role: entity_state           # 수정·삭제되는 상태
    key: order_id
    capture: cdc
    events_from: { order_created: created_at, order_paid: paid_at, order_cancelled: cancelled_at }
    measures_from: { amount: total_amount }
  order_items:
    role: event_stream
    key: [order_id, line_no]
    time: created_at
    capture: cdc
  customers:
    role: dimension
    key: customer_id
    capture: cdc
    history: scd2                # 등급·국가 변경 이력
    pii: { email: drop, customer_id: hash }
  products:   { role: dimension, key: product_id, capture: cdc, history: scd2 }
  categories: { role: dimension, key: category_id, capture: cdc, history: current }
relationships:
  - order_items.order_id   -> orders.order_id
  - orders.customer_id     -> customers.customer_id
  - order_items.product_id -> products.product_id
  - products.category_id   -> categories.category_id
identity_links:                  # 서로 다른 소스의 같은 사람
  - app_events.user_id ~ customers.customer_id  (normalize: sha256_salted)
definitions:                     # 업무 정의: 재질문에 사람이 답한 값
  revenue: { expr: order_items.quantity * order_items.unit_price, sign: net }
  order_count: { exclude: order_cancelled }
  timezone_for_calendar: UTC
marts:                           # 승인된 gold 마트 (§5 범용 연산). 자연어 요청 → LLM 초안 → 사람 승인
  - name: monthly_kpi_by_tier
    op: aggregate
    measures: [actors, revenue, orders]
    grains: [day, month]
    by: [customers.tier]
    as_of: event_time
  - name: view_to_paid_funnel
    op: sequence
    steps: [view, cart, order_paid]
    within: { actor: true, days: 7 }
    mode: ordered
  - name: repurchase_30d
    op: recurrence
    start: { action: order_paid, first: true }
    again: { action: order_paid }
    within_days: [30]
    cohort_grain: month
refresh: { every_minutes: 10 }   # 제안값
slack: { llm_dimension_allowlist: [categories.name, customers.tier] }
```

**소스 설정 검증 규칙 (하나라도 위반하면 실행하지 않는다)**
| 검사 | 내용 |
|---|---|
| 구조 | 필수 키, 알 수 없는 키, 타입. 오류는 키 경로로 표시한다(`marts[1].steps`) |
| 연결 | 계정이 읽기 전용인지(쓰기 권한이 있으면 거부), 테이블과 열이 실제로 있는지, 열 타입이 역할과 맞는지 |
| 키 | 선언한 key가 실제로 유일한지 표본 검사. 운영 중에는 갱신마다 전체 유일성 검사 |
| 수집 | `incremental`은 `event_stream`에만 쓸 수 있다. `entity_state`와 `dimension`은 `cdc` 필수(삭제를 잡기 위해). `incremental`에는 `overlap_minutes` 필수 |
| 관계 | 양쪽 열이 있는지. "여러 개 → 하나" 방향이 실제 데이터와 맞는지 |
| 연산 | 연산별 필수 선택지. 측정값의 더하기 가능 여부와 그레인 조합(§5.3). fan-out 위험 조합(§7) |
| 개인정보 | `pii: keep` 열은 `llm_dimension_allowlist`와 `by`에 쓸 수 없다 |
| 정의 | 마트가 쓰는 업무 정의(`revenue`, `order_count`)가 `definitions`에 있는지 |

- 소스 설정 파일의 sha256을 모든 실행 기록과 마트 메타데이터에 남긴다.
- 설정을 바꾸면 새 버전이 된다. 이전 버전으로 게시한 마트는 덮어쓰지 않는다. 새 버전 마트를 후보로 만들고, 검사를 통과하면 교체한다.
- 파일 소스(완료된 REES46·NASA·Online Retail II 파일 경로)는 `connection.kind: file`로 같은 형식을 쓴다. 테이블 대신 파일 목록을 적는다.

## 5. 범용 연산 6개

### 5.1 공통 선택지 (모든 연산)
| 선택지 | 의미 | 예 |
|---|---|---|
| `grains` | 시간 단위 | `[day, week, month]` |
| `by` | 나눠 볼 차원. 관계로 연결된 테이블 열 가능 | `[categories.name, customers.tier]` |
| `filter` | 대상 행 조건. 허용 연산자만 쓴다(비교, in, and/or, is null) | `price > 0` |
| `period` | 계산 기간 | `2019-10-01..2019-10-24` |
| `as_of` | 차원을 붙이는 시점 | `event_time`(그 당시) / `current`(지금) |

### 5.2 연산 정의
| 연산 | 하는 일 | 필수 선택지 | 예 |
|---|---|---|---|
| `aggregate` | 측정값을 그레인·차원별로 계산한다 | `measures`, `grains` | 일별 활동 사용자, 월별 매출, 카테고리별 주문 수 |
| `ratio` | 분자·분모 집계를 각각 계산해서 나눈다 | `numerator`, `denominator`, `grains` | 구매 전환율, 404 비율, 취소율, ARPU |
| `rank` | 측정값 순위를 매기고 상위 N개를 남긴다 | `measure`, `by`, `top_n` | 매출 상위 20개 상품, 카테고리별 인기 상품 5개(`within`) |
| `sequence` | 정해진 행동을 순서대로 따라간다 | `steps`, `within`, `mode` | 조회 → 장바구니 → 결제, 튜토리얼 → 첫 결제 |
| `recurrence` | 시작 행동 뒤 기간 안에 다시 일어났는지 본다 | `start`, `again`, `within_days` | D1·D7 리텐션, 30일 재구매율, 월별 코호트 |
| `window` | 시간 순서로 이전 값과 비교하거나 누적한다 | `measure`, `grains`, `function` | 전월 대비 증감률, 7일 이동 평균, 월 누적 매출 |

`window`의 `function`은 다음 중 하나다.
- `previous_period_change`
- `moving_average(n)`
- `cumulative_sum`
- `period_to_date`

### 5.3 측정값 종류와 그레인 규칙
- 측정값 종류: `count`, `count_distinct`, `sum`, `avg`, `min`, `max`
- **더할 수 있는 측정값**(`count`, `sum`)은 낮은 그레인 결과를 더해서 높은 그레인을 만들어도 된다.
- **더할 수 없는 측정값**(`count_distinct`, `avg`, 비율)은 높은 그레인에서 **원래 행으로 다시 계산**한다. 일별 값을 더하거나 평균 내는 설정은 검증기가 거부한다.
- 비율은 분자와 분모를 그 그레인에서 각각 계산한 뒤 나눈다. 분모가 0이면 결과는 NULL이다(0이 아님). 분자와 분모 값도 함께 남긴다.
- 금액은 고정 소수(NUMERIC)로 계산한다. 비율은 소수 6자리 반올림(제안값)으로 고정한다.

### 5.4 연산별 엄밀 규칙
- **rank**: 동점이면 키를 오름차순으로 정렬해 정한다. 실행할 때마다 같은 결과가 나와야 한다.
- **sequence**
  - `ordered`는 앞 단계가 처음 일어난 시각 **이후**에 다음 단계가 처음 일어나야 인정한다.
  - `reach`는 순서와 관계없이 도달 여부만 본다.
  - 같은 시각에 일어난 행동은 `event_id` 순서로 정한다.
  - 단계 수와 범위(`session` / `actor` + 일수)는 설정으로 정한다.
- **recurrence**
  - 관찰 기간이 모자란 시작 행동은 "관찰 부족"으로 표시하고 분모에서 뺀다. 예: 데이터 끝에서 30일이 안 남은 첫 구매.
  - 관찰 끝 시각은 마지막 완전한 날의 다음 날 00:00(UTC, 제외 경계)이다.
  - 기간 판정은 `(시작, 시작 + N일]`이다.
- **window**: 이전 기간이 데이터 범위 밖이면 결과는 NULL이다. 기간 일부만 있는 경우는 `partial_period` 표시를 붙인다.
- **공통**: 데이터가 기간 일부만 덮는 달·주에는 `partial_period = true`를 붙인다. Slack 응답에도 이 표시를 보인다.

### 5.5 연산별 범용 검사 (모든 마트에 자동 생성)
| 검사 | 대상 |
|---|---|
| 그레인 고유성(그레인 × 차원 한 줄) | 전 연산 |
| 고유 개수 ≤ 해당 행 수 | aggregate(count_distinct) |
| 더할 수 있는 측정값: 상위 그레인 = 하위 그레인 합 | aggregate |
| 0 ≤ 비율 ≤ 1(정의상 비율인 경우), 분모 0이면 NULL | ratio |
| 순위 연속, 상위 N 이하 | rank |
| 단계별 도달 수가 앞 단계 이하(ordered) | sequence |
| 재발생 ≤ 시작, 관찰 부족 제외 확인 | recurrence |
| 독립 계산과 대조: 작은 표본에서 원래 행으로 직접 계산한 값과 일치 | 전 연산 |

## 6. 수집과 갱신

### 6.1 증분 수집 (`event_stream`)
- 매 실행마다 `time ≥ (마지막 확인 시각 − overlap_minutes)` 범위를 다시 읽는다. 키로 중복을 없애고 새 행만 넣는다.
- 늦게 커밋된 행이 겹침 구간보다 더 늦으면 놓칠 수 있다. 그래서 다음 두 가지를 함께 둔다.
  - **동시 트랜잭션 시험**으로 겹침 구간이 충분한지 측정한다.
  - **하루 1회 전체 키 대조**(그날 운영 DB 키 집합 = 수집 키 집합)로 누락을 잡는다. 누락이 있으면 알리고 그 구간을 다시 읽는다.
- 읽은 행은 bronze(Iceberg)에 커밋하고, 커밋을 확인한 뒤에만 수집 위치를 전진한다.

### 6.2 CDC (`entity_state`, `dimension`)
- 데모 운영 DB에 논리 복제 슬롯을 하나 만든다. 작업기는 다음 순서로 처리한다.
  1. 슬롯에서 변경을 **훔쳐보기(peek)** 로 읽는다.
  2. bronze(Iceberg)에 변경 기록으로 커밋하고 확인한다.
  3. 그 뒤에 슬롯을 전진(advance)한다.
- 이 방식은 "최소 한 번" 전달이다. 같은 변경을 다시 받아도 결과가 같도록 `(LSN, 테이블, 키)`로 중복을 없앤다.
- 처음 시작할 때는 일관된 스냅샷을 먼저 뜨고, 그 스냅샷 시점부터 변경을 이어 받는다.
- 슬롯 지연과 보존 WAL 크기를 매 실행 기록한다.

### 6.3 사건 추출과 이력
- `events_from`의 시각 열은 사건이 된다. 예: `paid_at`이 채워지면 `order_paid` 사건이 생긴다.
- 열 값이 바뀌면 같은 사건 ID(`source:table:key:event_name`)의 내용을 고친다. 행이 삭제되면 사건도 지운다.
- `history: scd2` 차원은 변경 기록으로 버전을 만든다. 변경 시각은 커밋 시각이고, 커밋 시각은 사건 시각이 아니라는 점을 메타데이터에 남긴다.

### 6.4 마트 증분 갱신 (영향 범위)
영향 범위 = 이번 실행에서 **새로 들어오거나, 바뀌거나, 지워진 행**과 연결된 키 ∪ 바뀐 차원 구성원과 연결된 키.

| 연산 | 다시 계산하는 범위 |
|---|---|
| aggregate, ratio | 영향받은 기간(그레인 단위) 전체. 월 그레인이면 그 달 전체 |
| rank | 영향받은 기간 전체 |
| window | 영향받은 기간과, 그 기간을 참조하는 뒤쪽 기간(이동 평균 n, 다음 달 증감) |
| sequence | 영향받은 행위자(또는 세션)의 퍼널 행 → 그 행위자가 속한 기간 집계 |
| recurrence | 영향받은 행위자의 시작·재발생 판정 → 그 행위자가 속한 코호트 |
| `as_of: current` 차원을 쓰는 마트 | 차원 값이 바뀐 구성원과 연결된 키 전체 |

- 다시 계산한 결과는 dbt `incremental` 모델의 "영향 키 삭제 후 삽입"으로 후보 스키마에 만든다. 검사가 통과하면 한 트랜잭션으로 게시한다.
- 영향 범위가 마트의 일정 비율(제안값 30%)을 넘으면 전체 재계산으로 바꾼다.
- **하루 1회 전체 재계산 결과와 증분 결과를 대조**한다(AC-B10). 다르면 알리고 전체 재계산본으로 교체한다.

### 6.5 사용자 단위 순서형 퍼널의 기간 귀속 (사용자 결정 2026-11-30)
적용 대상: `op: sequence`이면서 범위가 행위자(`within.actor: true`)인 마트의 기간 집계. 세션 단위 퍼널(`within: session`)과 기존 세션 마트의 `session_start_date` 규칙에는 적용하지 않는다.

| 항목 | 규칙 |
|---|---|
| 귀속 시각 | 그 사용자의 퍼널 **첫 단계(첫 조회) 시각** |
| 달력·단위 | UTC 기준 일(`day`)과 월(`month`). 첫 단계 시각의 UTC 날짜·UTC 달에 귀속한다 |
| 다음 기간의 도달 | 이후 단계가 다음 기간에 일어나도 **시작 기간의 도달**로 센다. 예: 1월 첫 조회 → 2월 결제는 1월 퍼널의 결제 도달이다. 순서·범위 판정은 §5.4와 설정의 `within`을 따른다 |
| 미완료 퍼널 | 시작 기간에 귀속하고, **실제로 도달한 단계까지만** 센다 |
| 정정으로 시작 기간이 바뀔 때 | 이벤트 추가·정정·삭제로 첫 단계 시각이 다른 기간으로 옮겨지면 **이전 시작 기간과 새 시작 기간을 모두** 다시 집계한다. §6.4의 "그 행위자가 속한 기간"은 이 경우 갱신 전·후 시작 기간의 합집합이다 |
| 7일 범위 경계 (사용자 결정 2026-11-30) | `within: {actor: true, days: 7}`에서 첫 단계(첫 조회) 시각부터 결제 시각까지의 경과 시간을 UTC 시각 차이로 잰다. **168시간 이하이면 포함, 168시간 초과이면 제외**한다. 정확히 168시간에 결제해도 순서를 충족하면 결제 도달이다. 순서 판정(첫 단계 이후, 같은 시각은 `event_id` 순서)은 §5.4 그대로다. 이 경계는 기간 귀속(첫 단계 기준), 실제 결제·매출 지표, 재구매(`recurrence`) 규칙, 세션 단위 규칙을 바꾸지 않는다 |
| 다른 지표와의 관계 | 이 규칙은 퍼널 도달 집계에만 쓴다. 결제·매출을 실제 결제 시각의 날짜·달로 집계하는 지표(aggregate 등)는 바뀌지 않는다. 퍼널의 결제 도달 수를 월별 결제 수나 매출로 해석하지 않는다 |

이번 결정에서 제외(미정)
- 주(`week`) 단위 귀속과 주 시작 요일
- 세션 단위 퍼널의 기간 귀속

## 7. 조인 규칙

조인 SQL은 사람이 쓰지 않는다. `relationships` 선언을 보고 생성기가 경로를 찾는다.

| 조인 종류 | 처리 |
|---|---|
| 여러 개 → 하나 (팩트 → 차원) | 자동 |
| 여러 단계 연결 (주문 상세 → 상품 → 카테고리) | 자동. 최대 3단계(제안값) |
| 시점 기준 (SCD2) | `as_of: event_time`이면 `valid_from ≤ 사건 시각 < valid_to`인 한 버전과 붙인다. 정확히 한 버전과 맞지 않으면 검사 실패 |
| 키가 없는 행 | 버리지 않고 "알 수 없음" 구성원으로 묶는다 |
| 하나 → 여러 개 (팩트 → 팩트) | 각 측정값을 **자기 그레인에서 먼저 집계한 뒤** 공통 키로 합친다. 다른 그레인의 측정값을 같은 행에서 바로 합산하는 설정은 거부한다 |
| 시간 순서로 엮기 | 일반 조인이 아니라 `sequence`·`recurrence`로 처리한다 |
| 다른 소스끼리 (`identity_links`) | 양쪽 키를 같은 규칙으로 정규화한 뒤 연결한다. 연결률(연결된 행 비율)을 실행 기록에 남긴다 |
| 다대다, 범위·유사도 조인 | 1차 범위 밖. 설정 검증기가 거부한다 |

- 관계 선언이 데이터와 다르면(예: "하나" 쪽 키가 중복) 마트를 게시하지 않는다.
- 운영 DB에 외래 키 제약이 있으면 관계 초안을 자동으로 만든다. 최종 확인은 사람이 한다.

## 8. 데이터 구조와 상태

### 8.1 계층
| 계층 | 위치(로컬) | 내용 |
|---|---|---|
| 운영 DB | 데모 PostgreSQL(별도 컨테이너) | 재생기·시뮬레이터가 쓰는 원천 테이블 |
| bronze | Iceberg 테이블 `bronze.<source>_<table>` | 추출한 원 행, CDC 변경 기록(LSN 포함), 실시간 경로가 쌓은 앱 로그. 지우지 않는다. 다시 계산의 근거 |
| silver | PostgreSQL `silver` 스키마 | `events_common`(공통 사건), `<table>_current`(현재 상태), `<dim>_scd2` |
| gold | PostgreSQL `gold_<source>` 스키마 | gold 마트(연산 결과). 열에 `config_sha256`, `refresh_run_id` |
| 지표 목록 | MetricFlow 정의(YAML, 생성기가 작성) | gold 마트를 가리키는 semantic model과 metric |

### 8.2 관리 테이블 (`ctl` 스키마)
| 테이블 | 내용 |
|---|---|
| `ctl.source_registry` | source_id, 소스 설정 sha256, 버전, 상태, 마지막 게시 시각 |
| `ctl.capture_position` | 테이블별 수집 방식, 위치(증분: 마지막 확인 시각과 겹침 구간 / CDC: 확인된 LSN), 마지막 성공 시각 |
| `ctl.capture_run` | 수집 실행마다 범위, 읽은 행 수, 새 행 수, 중복 제거 수, 결과 |
| `ctl.mart_registry` | mart_id, 연산, 소스 설정 sha256, 생성 코드 커밋, 상태, 게시 버전, 마지막 검사 결과 |
| `ctl.refresh_run` | 갱신 실행마다 영향 범위(기간·키), 처리 행 수, 검사 결과, 게시 여부, 지연 |

### 8.3 상태 전이
- **소스**: `draft` → `validated` → `connected` → `capturing` → `onboarded`. 스키마 변경을 감지하면 `paused_schema_change`.
- **마트**: `planned` → `built`(후보) → `tested`(검사 통과) → `published` → `registered`(지표 목록 반영). 검사에 실패하면 `failed_candidate`가 되고 게시본은 직전 것을 유지한다.
- **수집 위치**: bronze 커밋을 확인한 **뒤에만** 전진한다. 실패하면 이전 위치에서 다시 읽는다.

## 9. 기술 구성 (로컬)

| 역할 | 선택 | 다른 후보 | 이유 | 단점 |
|---|---|---|---|---|
| 운영 DB | PostgreSQL 컨테이너(기존과 분리, `wal_level=logical`) | MySQL | 기존 기술과 같고 논리 디코딩이 내장돼 있다 | 실제 서비스 DB가 MySQL이면 커넥터가 따로 필요하다 |
| 증분 추출 | Python 수집기(psycopg) | Kafka Connect JDBC Source | 겹침 구간 재조회와 전체 키 대조를 원하는 대로 넣을 수 있다 | 직접 만든 코드라 시험이 필요하다 |
| CDC | 복제 슬롯 SQL 읽기 + wal2json(또는 pgoutput 해석) | Debezium | Kafka 없이 동작한다 | 경계 사례를 직접 다뤄야 한다(U-08) |
| bronze | Iceberg(로컬 카탈로그, 실시간 경로와 공용) | 기존 `lake_io` | 실시간 경로와 같은 표준 테이블 형식, 클라우드(BigQuery·Lakehouse 카탈로그)와 같은 구조(D-19) | 카탈로그·작은 파일 관리가 새로 필요하다 |
| silver·gold(DW) | PostgreSQL | DuckDB, ClickHouse | 동시 접속과 트랜잭션 게시 | 큰 데이터 집계는 느리다 |
| 연산 엔진 | 생성기(Python) → dbt 모델(Jinja 매크로) | Spark | dbt 검사, 문서, 계보를 그대로 얻는다 | 복잡한 연산(sequence)은 SQL이 길어질 수 있다 |
| 지표 목록 | MetricFlow(로컬 CLI) | Cube | Postgres와 BigQuery를 모두 지원 | 로컬에서는 CLI·라이브러리로만 쓴다 |
| 실행 관리 | Airflow | Dagster | 완료된 3단계에서 쓰던 도구 | 10분 주기면 실행 기록이 많이 쌓인다 |

- Iceberg 카탈로그 종류와 파일 저장 위치(로컬 파일 시스템)는 데브가 정한다. 과거 결정대로 MinIO 없이 로컬 파일 시스템을 기본으로 한다.
- 버전은 착수할 때 데브가 고정한다. 클라우드 대응은 `cloud.md`.

## 10. 보안과 예외 처리
| 상황 | 처리 |
|---|---|
| 운영 DB 접근 | 읽기 전용 계정, 최소 권한(필요한 테이블만). 복제본 또는 CDC로 읽는다. 기본 서버에 무거운 쿼리 금지 |
| 비밀값 | `.env`(로컬, Git 제외)와 비밀 저장소. 소스 설정에는 이름만. 로그·PR·Slack에 출력 금지 |
| 개인정보 | 소스 설정의 `pii` 규칙(hash/drop)을 추출 직후 적용한다. 원문은 접근이 제한된 bronze에만 둔다 |
| CDC 슬롯 | 슬롯 지연과 보존 WAL 크기를 감시한다. 임계값(제안값 2 GiB)을 넘으면 알린다. 슬롯 삭제는 사람이 정한다 |
| 스키마 변경 | 열 추가는 기록만 하고 계속한다. 열 삭제·이름 변경·타입 변경은 해당 테이블 수집을 멈추고 알린다 |
| 수집 실패 | 위치(커서·LSN)를 전진시키지 않는다. 같은 범위를 다시 읽어 키로 중복을 제거한다 |
| 품질 검사 실패 | 게시하지 않고 직전 게시본을 유지한다. 실패 사유를 남긴다 |
| 갱신 겹침 | 같은 마트 갱신은 한 번에 하나(잠금). 앞 갱신이 안 끝나면 다음 주기는 건너뛰고 기록한다 |
| 합성 데이터 | 재생기·시뮬레이터가 만든 행에는 `data_origin`(replay / simulated_change)을 붙인다. 분석 결론에는 쓰지 않는다 |
| LLM | `nl-mart.md` §3 |

## 11. 시험 방법과 정답지

기존 프로젝트 PostgreSQL(`elp-stage0-postgres-1`)은 건드리지 않는다. 데모 운영 DB는 별도 컨테이너로 두고, 논리 복제 설정은 그쪽에만 한다.

| 수준 | 방법 | 확인하는 것 |
|---|---|---|
| ① 일괄 적재 | CSV·xlsx를 운영 DB 테이블에 넣는다 | 연결, 매핑, 마트 생성이 소스 설정만으로 되는지 |
| ② 계속 유입 | 재생기로 원래 시각 순서대로 INSERT한다. 배속으로 조절한다 | 증분 추출, 주기 갱신, 늦은 커밋 행 누락 0 |
| ③ 수정·삭제 | 변경 시뮬레이터로 주문 상태 변경, 취소, 고객 등급 변경, 삭제를 넣는다 | CDC 반영, SCD2 이력, 삭제 처리 |
| ④ 동시 트랜잭션 | "번호는 먼저, 커밋은 나중"인 트랜잭션을 섞는다 | 겹침 구간 재조회가 늦은 커밋 행을 잡는지 |

**데모 데이터 (제안, 범위는 U-02)**
| 원본 | 들어가는 곳 |
|---|---|
| Online Retail II(일부 기간) | 운영 DB `orders`, `order_items`, `customers`, `products` |
| REES46(일부 날짜) | 실시간 경로의 앱 로그 → bronze `shop_events`. 상품·카테고리는 운영 DB `products`, `categories` |
| NASA 웹 로그 | 파일 소스(완료된 파일 경로 유지) |

**정답지(오라클)**
- 수준 ①·②: 같은 데이터를 **파일 경로로 만든 완료 결과(G0~G2)**와 정렬 후 전행 대조·체크섬으로 같아야 한다.
- 수준 ③: 시뮬레이터가 남긴 변경 목록으로 **독립적으로 계산한 기대값**과 같아야 한다.
- 범용 연산의 새 마트: 작은 표본에서 원래 행으로 직접 계산한 값과 같아야 한다.

**엔진 단위 시험 (LLM 없음)**
- 연산 6개와 소스 설정 검증기의 단위 시험: 시험 진행자(개발자 역할)가 소스 설정을 직접 쓴다. LLM은 쓰지 않는다. 실패했을 때 엔진 문제인지 LLM 해석 문제인지 가르기 위해서다.
- 직접 계산값 대조: 생성된 마트를 위 정답지와 대조한다.
- 검증 실패 시 기존 결과 보존: 검사에 실패한 후보는 게시하지 않고 직전 게시본을 유지한다.
- 별도의 "요청 5개 증명" 단계는 두지 않는다. 제품 코드 변경 0은 L5·L6에서 Git 차이로 기록한다. 만들어지지 않은 요청은 부족한 연산·선택지로 기록하고, 확장 여부는 사용자가 정한다.

### 11.1 SCD2 검증: 시뮬레이터 합성 변경 (D-22)

원천 데이터(Online Retail II, REES46)에는 고객 등급 열도, 값이 바뀐 이력도 없다. 그래서 AC-B06은 변경 시뮬레이터가 만든 합성 변경으로 검증한다.

**절차**
1. 운영 DB(데모)에 Online Retail II 주문·고객을 적재한다.
2. 시뮬레이터가 `customers.tier`의 초기값과 등급 변경(UPDATE), 일부 고객 삭제를 넣는다. 각 변경은 커밋되고 CDC로 bronze에 들어간다. SCD2의 변경 시각은 커밋 시각이다(§6.3).
3. 결제 사건 시각 `paid_at`은 원본 `InvoiceDate`에서 만든다. 시간대는 D-26(`Europe/London` 현지 시각)을 따른다.
4. silver에서 `customers_scd2` 버전을 만들고, gold에서 "결제 당시 등급"(`as_of: event_time`)으로 집계한다.
5. **정답지**: 시뮬레이터가 남긴 변경 목록(고객, 등급, 커밋 시각)만으로 결제별 당시 등급을 따로 계산한다. 시스템 결과와 행 단위로 같아야 통과다.

**등급 생성 규칙 (제안, 바꿀 수 있음)**: 누적 구매액 기준. 고객의 누적 순매출이 기준(예: 1,000)을 넘는 시점 뒤에 `basic → plus`로 바꾼다. 규칙과 seed를 고정해 같은 입력이면 같은 변경 목록이 나오게 한다.

**반드시 넣을 경계 사례**
| 사례 | 기대 |
|---|---|
| 결제 시각 = 변경 커밋 시각 | 새 버전과 맞는다(시작 포함) |
| 짧은 간격의 여러 번 변경 | 변경마다 버전이 남는다 |
| 고객 삭제 | 현재 버전이 닫힌다. 그 전 결제는 당시 버전을 유지한다 |
| 커밋 순서 뒤섞임 | 커밋 시각 기준으로 버전이 정렬된다 |
| 등급 이력이 없는 고객의 결제 | "알 수 없음" 구성원 |
| 버전 겹침(잘못된 입력) | 결제가 두 버전과 맞으면 검사 실패, 게시하지 않는다 |

- 시뮬레이터가 만든 변경과 결과에는 `data_origin = simulated_change`를 붙인다. 기능 검증용이며 분석 결론에는 쓰지 않는다.
- 데브의 기존 합성 시점 조인 실측(경계 3개)을 이 규모로 넓힌다.

## 12. 수용 조건
| ID | 기능 | 수용 조건 |
|---|---|---|
| AC-B01 | 소스 설정 검증 | §4 규칙 위반 사례를 하나씩 넣으면 모두 실행 전에 거부되고, 오류에 키 경로가 나온다 |
| AC-B02 | 연결 점검 | 쓰기 권한 계정, 없는 열, 역할과 맞지 않는 타입, 중복 키를 각각 거부한다 |
| AC-B03 | 증분 추출 | 재생기 유입과 동시 트랜잭션 시험에서 원본 행 집합 = 수집 행 집합(누락 0, 중복 0) |
| AC-B04 | CDC | 시뮬레이터 변경 목록의 모든 INSERT/UPDATE/DELETE가 순서대로 반영된다. 멈췄다 다시 시작해도 누락·중복 0 |
| AC-B05 | 사건 추출 | `events_from` 시각 열이 사건이 된다. 값이 바뀌면 사건이 고쳐지고, 행이 삭제되면 사건도 빠진다 |
| AC-B06 | SCD2 | 버전 구간이 반열림 `[valid_from, valid_to)`. 현재 행은 하나. 사건마다 정확히 한 버전과 맞는다 |
| AC-B07 | 범용 연산 | 6개 연산 각각 fixture 기대값과 일치하고, §5.5 범용 검사를 통과한다 |
| AC-B08 | 완료 결과 동등성 | 범용 연산으로 다시 만든 G0~G2 마트가 기존 게시본과 행 단위로 같다 |
| AC-B09 | 조인 | §7 조인 종류별 fixture를 통과한다(여러 단계, SCD2 시점, 알 수 없음, fan-out 거부) |
| AC-B10 | 주기 갱신 | 유입 중 N회 갱신한 최종 마트 = 같은 데이터로 처음부터 만든 마트. 갱신 도중 실패하면 직전본 유지 |
| AC-B11 | DB 경로 = 파일 경로 | 같은 데이터에서 운영 DB 경로 마트와 파일 경로 마트가 같다 |
| AC-B12 | 개발 없이 새 마트 | 연산 범위 안의 마트는 제품 코드 변경 없이 소스 설정만으로 생성되고 직접 계산값과 일치한다. B3 단위 시험과 L5·L6 기록으로 확인한다 |
| AC-B13 | 갱신 지연 | 유입부터 gold 게시까지 지연을 기록한다. 목표는 갱신 주기 × 2 이하(제안값) |
| AC-B14 | bronze 합류 | 실시간 경로가 bronze에 쌓은 로그로 만든 silver 행 집합 = 같은 구간 원본 이벤트 집합(누락·중복 0) |

## 13. 단계 B0~B5

| 단계 | 내용 | 통과 조건 | 실패 시 |
|---|---|---|---|
| B0 가능성 실험 | ① 복제 슬롯 SQL 읽기(wal2json 또는 pgoutput)로 INSERT/UPDATE/DELETE와 재시작을 잡는지 ② 겹침 구간 증분 추출이 동시 트랜잭션에서 누락 0인지 ③ `sequence` 연산을 dbt 모델로 만들 때 기존 순서 퍼널과 같은 결과가 나오고 시간이 허용 범위인지 ④ MetricFlow가 생성된 마트를 자동 등록할 수 있는지 | 각 실험의 판정(가능 / 조건부 가능 / 불가능)과 근거 기록 | 불가능이면 대안으로 바꾸고 다시 실험한다. 대안도 안 되면 사용자에게 보고한다 |
| B1 소스 설정·연결 | 소스 설정 스키마, 검증기, `inspect`, 데모 운영 DB 일괄 적재, bronze 원천 표시 방식 | AC-B01, AC-B02 | 검증 규칙을 보강한다 |
| B2 추출 | 증분과 CDC → bronze(Iceberg), 재생기 유입, 변경 시뮬레이터, 동시 트랜잭션 시험 | AC-B03, AC-B04, AC-B05 | 누락·중복이 0이 될 때까지 다음 단계로 가지 않는다 |
| B3 범용 연산 | 연산 6개, 범용 검사, 연산·검증기 단위 시험(소스 설정 직접 작성, LLM 없음), 직접 계산값 대조, G0~G2 마트 재현 | AC-B07, AC-B08, AC-B12 중 단위 시험 | 동등성이 깨지면 원인을 고치기 전에 진행하지 않는다 |
| B4 조인·이력 | 관계 경로, SCD2(§11.1 시뮬레이터 합성 변경), 알 수 없음, fan-out 거부, 소스 간 연결 | AC-B06, AC-B09 | 지원 조인 종류를 줄이고 기록한다 |
| B5 주기 갱신 | 영향 범위 계산, 증분 게시, 갱신 겹침 방지, 지연 기록, 하루 1회 대조 | AC-B10, AC-B11, AC-B13 | 해당 연산은 전체 재계산으로 바꾸고 기록한다 |

### 13.1 단계별 출발점과 진행 상황 (2026-12-01)

> 요약 상태(① 개발 ② 격리 시험 ③ 실제 환경 검증)는 `docs/plan.md` §4를 따른다(D-31). 아래는 세부 기록이다.

처음부터 만들지 않는다. 아래 "출발점"을 가져와 고치고, 부족한 경계만 새로 시험한다. 데브 결과는 데브 작업 공간 `elp-dev-operations/controller-v2/v21/<단계>/`의 인계(handoff)·영수증(receipt)에 있고, main에는 아직 병합되지 않았다.

| 단계 | 출발점: main에 있는 코드·결과 | 출발점: 보존 브랜치·데브 기존 산출물 | 데브 v21 진행 결과 | 남은 것 |
|---|---|---|---|---|
| B0 | `src/generalization/p0_*`, `scripts/prepare_p0_pg_once.py`, 문서 `docs/p0-*.md`(#381) | P0 CDC 실측 영수증(pgoutput, 재시작), P0 순서 퍼널 실측 | 실험 4개 판정: ① 가능 ② 조건부(겹침 + 전체 키 대조) ③ 조건부(기존과 차이 0행, 모델당 약 0.28초, 기본 플래너에서는 15초 제한 초과 사례) ④ 조건부(합성 마트를 `mf list metrics`가 자동 발견) | ③ 허용 시간(U-13) |
| B1 | `src/generalization/source_v2`, `scripts/elp`(#379), `demo_input_*`(#380) | 데브 P1 데모 운영 DB(별도 컨테이너, 네트워크 없음)·적재·읽기 역할 | 후보 패치: AC-B01(`op: custom` 출처 키, 배타 필드, 인라인 SQL 거부), AC-B02(쓰기 권한 거부 `writes_observed`), bronze `data_origin` 규칙(real/replay/simulated_change). 시험 35건 통과 | 패치 병합, `kind: file` 파일 목록 형식 |
| B2 | 1단계 수집 코드(`src/ingest/records.py`, `identity.py`), 재생기 | 데브 P2 PostgreSQL 재생·CDC 실측 | AC-B03~05 제한 범위 통과: PostgreSQL 18.7 → Iceberg v2(PyIceberg, 로컬 SQLite 카탈로그). 늦은 커밋 회수, 쓰기 직전·커밋 직후 종료 재현, CDC 재시작 후 추가 반영 0, 삭제 반영 | 표본(4~6행)을 데모 데이터로 확대, Airflow 태스크화, 병합 |
| B3 | 2단계 `dbt/stage2`(모델 14개·검사 85건), `src/generalization`의 G0~G2 생성기 | P3 초안 브랜치, P3 동등성 증거(G1 2개·G2 3개, 7,317행 전행 일치) | 단위 통과(2026-12-01): 연산 6개 단위 수용(AC-B07 단위), AC-B12 단위 수용, D-26 업무 정의 적용, D-28 행위자 reach 적용. AC-B08은 D-27 대체 검증으로 수용(NASA 89,783행, REES46 G0 6,590행 전행 일치). 영수증 상태 HOLD | AC-B07 전체(모든 마트에 §5.5 검사를 자동 적용하는 공용 실행), 병합. 과거 게시 동등성은 "확인되지 않음" |
| B4 | `dbt/stage2_scd2`, `src/ingest/scd2_*` | P4 초안 브랜치, 합성 시점 조인 실측 | 제한 범위 완료: §11.1 경계 6개를 실제 CDC → Iceberg → silver → gold로 검증(고정 PostgreSQL 트랜잭션 5개로 변경 생성), AC-B09 §7 fixture 수용(소스 간 식별자 연결률 기록 포함) | 표본 확대, 누적 구매액 규칙 시뮬레이터(제안), 병합 |
| B5 | `dags/daily_batch.py`, `src/ingest/pg_*_publish.py`(원자 게시·실패 시 직전본) | P5 초안 브랜치(N-11 준비) | 제한 범위 통과: AC-B10(합성 재생, PostgreSQL·Iceberg·gold 실제 커밋), AC-B11(NASA 실데이터 64줄, 마트 3종 전행 일치), AC-B13 지연 기록 | 표본 확대, Airflow 10분 DAG 실행, 병합 |

- **통합 후보 (2026-12-01 21시, 데브)**: B0~B5 후보를 하나의 패치(100개 경로)로 합쳤다. Airflow 3.4에서 `batch_refresh`(CDC 선택 태스크 포함)와 `batch_daily_close`가 스케줄러로 자동 생성·실행됐다(10분 갱신은 실제 시계, 일일은 격리 시계). ctl 관리 테이블 읽기·쓰기, MetricFlow 자동 발견, 승인된 `inspect`를 포함한다. main에는 #395(`35c14da`)로 반영됐고 배치 예약은 처음 등록할 때 일시 정지 상태다. 실제 시계 자동 게시 성공·장시간 운영·실데이터 gold·R5 연결은 미실측이다.
- AC-B14(bronze 합류)는 실시간 경로 R5에서 확인한다.
- 단계마다 기존 게시본, 실패 기록, 보호 파일이 바뀌지 않았는지 확인한다.

**중단 기준**
- B2에서 누락이나 중복이 한 번이라도 나오면 다음 단계로 가지 않는다. "대부분 맞음"은 통과가 아니다.
- B3의 완료 결과 동등성이 깨지면 범용화를 멈춘다.
- 같은 연산을 소스마다 고쳐야 하는 일이 두 번 이상 생기면 그 연산의 범용성 가설이 틀린 것으로 보고 범위를 줄인다.
- 단위 시험과 L5·L6 기록에서 연산 범위 안 요청이 제품 코드 변경 없이 만들어지지 않으면 "개발 없이 새 마트"를 주장하지 않는다.
- 검사에 실패한 마트는 게시하지 않고 직전 게시본을 유지한다.

## 14. 다시 쓰는 완료 결과
| 완료 결과 | 이 경로에서 |
|---|---|
| 파일 리더(csv, 텍스트, xlsx), 원자 게시 | 그대로 쓴다. 파일 소스는 `connection.kind: file` 커넥터 |
| 로그 종류별 마트 템플릿(`request_*`, `transaction_*`, REES46 호환 3종) | B3에서 범용 연산으로 대체한다. 대체 후에도 기존 게시 결과와 같아야 한다. 대체 전까지 그대로 둔다 |
| 소스 계약 v1(`sources/*.yaml`) | 소스 설정(v2)으로 옮긴다. v1 파일은 이력으로 남긴다 |
| 소스 설정 검증기(#379), 파일 입력 매핑(#380), B0 미리보기·오라클(#381) | B0·B1에서 그대로 쓴다. 검증기에는 `op: custom`과 출처 키(`sql_sha256`, `generated_by`, `approved_by`, `approved_at`, `label`)를 추가해야 한다 |
| 재생기(5단계) | 운영 DB 유입과 실시간 경로 앱 로그 발생에 쓴다 |
| `lake_io` | 완료 단계의 파일을 그대로 둔다. 새 bronze는 Iceberg다 |
| 기존 게시본, 실패 기록, 보호 파일 | 바꾸지 않는다 |

## 15. 진행 현황

§13.1로 옮겼다. 전체 요약은 `docs/plan.md` §4.

## 16. 참고 자료
- Debezium PostgreSQL 커넥터와 논리 디코딩 출력 플러그인: https://debezium.io/documentation/reference/stable/connectors/postgresql.html , https://debezium.io/documentation/reference/stable/postgres-plugins.html
- dbt Semantic Layer(MetricFlow, Apache 2.0, 로컬 CLI, Postgres·BigQuery 지원): https://docs.getdbt.com/docs/use-dbt-semantic-layer/sl-architecture , https://docs.getdbt.com/docs/build/metricflow-commands
- PostgreSQL 논리 디코딩 SQL 함수와 wal2json은 B0에서 공식 문서로 확인한다. 버전 호환은 착수할 때 다시 확인한다.
