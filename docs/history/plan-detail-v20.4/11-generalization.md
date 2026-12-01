# 범용 로그 마트 자동화와 Slack 대시보드, 관리형 GCP 이전 (v18 신설, 17장)

> **v19 우선 규칙**: 사용자가 운영 DB 기반 흐름(18장, `docs/plan-detail/12-generic-db-mart.md`)을 채택했다. 이 장의 G0~G2 결과와 G3·G4 검증 기록은 유지한다. **v20.1: G3·G4는 독립 선행 단계로 두지 않고 18장 N3(채널·권한·승인 전 차단)과 N6(자동 등록·Slack 연결·자연어 생성→승인→조회 종단 시험, v20.3)에서 필요한 부분만 검증한다. 남은 메뉴 날짜 선택·데모 시간 검증은 후순위다(18.19 #18).** G5·G6은 보류하고 18장 P5·P8로 대체한다. 두 장이 다르면 18장이 우선한다.

> v18에서 새로 추가한 장이다. 앞선 0~16장(파일 00~10)은 REES46 기준 로컬 플랫폼의 기획이며 그대로 둔다. 이 장의 클라우드 구성(17.13)은 범용화 단계에 한해 8.3의 클라우드 대응표보다 우선한다.
> 이 장의 처리량·시간·비용 수치는 모두 제안값이며, 착수 후 측정해서 정한다. 사용자 결정은 2026-11-27 대화에서 받았다.

---

## 17. 범용화 단계

### 17.1 목적과 가설
**목적**: "새 로그를 이렇게 세팅하면 데이터 마트까지 자동으로 만들어지고, Slack에서 그 마트를 기준으로 대시보드를 바로 볼 수 있다"는 흐름을 처음부터 끝까지 한 번에 보여 준다. 그리고 같은 구성을 Google Cloud 관리형 서비스로 옮겨 **로컬과 같은 결과**가 나오는지 확인한다.

**가설 (검증 대상)**
- H1. 소스 계약 파일(YAML) 한 장과 검증된 마트 패턴 묶음만으로, 서로 다른 세 종류의 로그에서 마트를 만들 수 있다.
- H2. 마트 패턴마다 지표 정의를 함께 생성하면, Slack 메뉴와 자연어 질의가 **SQL을 새로 쓰지 않고** 지표 목록만으로 동작한다.
- H3. 엔진에 따라 달라질 수 있는 계산(대리 키, 해시, 반올림, 동점 처리)을 SQL 밖에서 고정하면, PostgreSQL과 BigQuery에서 마트 결과가 행 단위로 일치한다.

### 17.2 현실적인 한계
- **완전 자동이 아니다.** 사람이 소스 계약 한 장을 쓰고 확인한다. 업무 정의(주문이 무엇인지, 세션을 무엇으로 볼지), 정제 기준, 데이터 한계는 데이터만으로 정할 수 없다. 데모에서는 "세팅 한 장만 쓰면 나머지는 자동"이라고 정확히 말한다.
- **지원하는 로그 종류는 세 가지뿐이다**(17.4). 측정·메트릭, 애플리케이션 텍스트 로그, 상태 변경 기록(CDC)은 이번 범위가 아니다.
- **실시간을 지원하는 마트 패턴은 일부다.** 세션 퍼널이나 7일 후속 구매처럼 기간이 필요한 패턴은 실시간으로 만들지 않는다.
- **LLM은 해석을 틀릴 수 있다.** 그래서 LLM은 지표 목록 중 하나를 고르는 일만 하고, 사용자가 확인 버튼을 눌러야 실행된다(17.9).
- **공개 데이터의 이용 조건**
  - NASA 웹 로그: 재배포는 자유다. 다만 제공자가 일반 트래픽 패턴 이외의 분석은 하지 말라고 요청했다. 호스트(IP) 단위의 분석이나 노출은 하지 않는다.
  - Online Retail II: CC BY 4.0이라 출처 표기가 필요하다.
- **과거 데이터다.** "지난주" 같은 상대 날짜는 오늘이 아니라 **그 데이터의 마지막 날짜**를 기준으로 해석한다.
- **클라우드는 비용이 든다.** 관리형 서비스 중 Cloud Composer, Managed Kafka, Dataproc 클러스터, 최소 인스턴스를 둔 Cloud Run은 켜져 있는 동안 계속 과금된다. 결제 계정 연결과 예산은 로컬 단계가 끝난 뒤 사용자에게 다시 확인한다.
- 장비: 8코어, 약 15 GiB RAM, 디스크 여유 약 722 GB(2026-11-27 확인). 로컬 LLM은 메모리 문제로 기본안에서 뺀다.

### 17.3 대상 사용자와 데모 시나리오
| 역할 | 누구 | 필요한 것 |
|---|---|---|
| 세팅하는 사람 | 본인(데이터 엔지니어 역할) | 소스 계약 작성법, 검증 오류 메시지, 생성된 마트 목록 |
| 질문하는 사람 | 본인(현업 역할), 면접관 | Slack 메뉴나 자연어로 지표를 보고 차트를 받는 경험 |
| 검토자 | 채용 담당자, 현업 엔지니어 | 범용성 근거(서로 다른 세 데이터), 로컬과 클라우드 결과 대조 기록 |

**데모 시나리오 (목표는 2~3시간 안에 끝나는 크기, 제안값)**
1. `sources/nasa_http.yaml`을 작성하고 원본 파일을 지정한다.
2. `make onboard SOURCE=nasa_http`를 실행한다. 계약 검증 → 수집·원본 보존 → 프로파일링 → bronze/silver → 마트 생성 → dbt 검사 → 원자 게시 → 지표 목록 등록이 차례로 돈다.
3. Slack에서 `/mart`를 입력해 메뉴가 뜨면 [nasa_http] [요청 상태 비율] [일별] [1995-07-01~07-07]을 고른다. 차트 이미지와 요약 숫자가 돌아온다.
4. 자연어로 `@mart-bot nasa에서 404 추이 보여줘`라고 묻는다. 봇이 "요청 상태 비율 · 상태 404 · 일별 · 데이터 마지막 7일(1995-07-25~07-31)로 볼까요?"라고 되묻고, [보기]를 누르면 3과 같은 결과가 나온다.
5. 같은 방법으로 REES46과 Online Retail II에도 질의한다.
6. 같은 소스 계약과 같은 입력으로 GCP에서 실행하고, 결과 대조 리포트를 보여 준다.

### 17.4 지원하는 로그 종류와 데모 데이터
| 종류 | 한 줄의 의미 | 데모 데이터 | 크기 | 범용성 시험 포인트 |
|---|---|---|---|---|
| ① 사용자 행동 이벤트 (`event`) | 누가, 언제, 무엇을, 어디에 했다 | REES46 2019-10-01~10-03 (기존 bronze 재사용) | 3,562,876행(기존 실측 1,244,245 + 1,191,328 + 1,127,303) | 세션 컬럼 있음, UTC, 기존 결과와 대조 가능 |
| ② 요청·접속 로그 (`request`) | 어떤 요청이 왔고 결과는 무엇이었다 | NASA KSC HTTP 로그 1995년 7월 | 압축 20.7 MB, 비압축 205.2 MB. 행 수는 착수 시 측정 | 사용자 ID·세션 없음, 시간대 −0400, 정규식으로 파싱하는 텍스트 형식 |
| ③ 거래·주문 기록 (`transaction`) | 거래 한 줄과 금액 | UCI Online Retail II (2009-12~2011-12) | 1,067,371행, xlsx 43.5 MB | 수량·단가·취소(송장 번호가 C로 시작), 고객 ID 결측, 영국 파운드 |

- REES46을 넣는 이유는 **기존 결과와 새 구조의 결과를 대조**하기 위해서다(G0 단계).
- 데이터가 2~3시간보다 오래 걸리면 기간을 줄인다(예: Online Retail II를 3개월로). 줄인 범위는 소스 계약에 기록한다.

### 17.5 전체 흐름
```
sources/<id>.yaml ──▶ [계약 검증] ─실패→ 오류 목록 (실행 안 함)
        │
        ▼
원본 파일 ─▶ raw(SHA 고정, 그대로 보존) ─▶ [프로파일링] ─▶ 데이터 특성 보고서
        │                                   (결측률, 고유값 수, 시각 범위, 후보 키)
        ▼
bronze_<id> (원문 문자열 그대로, 결정적 event_id)
        │ 계약의 정제 규칙: 격리 / 플래그 / 결측 표시
        ▼
silver: 공통 이벤트 모델 (17.7)
        │ 마트 패턴 생성기 (계약의 marts 목록 × 패턴 라이브러리)
        ▼
dbt 모델·검사 생성 ─▶ 후보 스키마 ─▶ dbt 검사 ─▶ 원자 게시 (기존 9.3 계약)
        │
        ▼
지표 목록 등록 (MetricFlow semantic model + metric)
        │
        ▼
Slack 봇: 메뉴(B) / 명령(A) / 자연어+확인(D) ─▶ 지표 질의 ─▶ 차트 PNG + 요약
        
[실시간] 계약에서 stream을 켠 소스만: 재생기 ─▶ Kafka ─▶ Spark Streaming ─▶ 실시간 지표 테이블
[클라우드] 같은 계약·같은 입력·같은 코드 커밋 ─▶ GCS / Dataproc / BigQuery ─▶ 결과 대조 리포트
```

### 17.6 소스 계약 (YAML)
소스마다 파일 하나다. **데이터와 의미만** 담고, 실행 환경(경로, 접속 정보, 버킷)은 담지 않는다. 환경은 실행 옵션 `TARGET=local|gcp`와 환경 프로필로 고른다.

```yaml
contract_version: 1
source_id: nasa_http            # ^[a-z][a-z0-9_]{1,30}$
log_type: request               # event | request | transaction
description: NASA KSC 웹 서버 접속 로그 (1995-07)
license: { name: "freely redistributable", attribution: "NASA KSC / ITA" ,
           usage_note: "일반 트래픽 패턴 분석만" }
input:
  files: [NASA_access_log_Jul95.gz]
  format: { type: text_regex, pattern: common_log }   # csv | jsonl | text_regex | xlsx
  encoding: latin-1
  timezone: "-04:00"            # 원문 시각의 시간대. 저장은 항상 UTC
fields:                          # 공통 모델(17.7) 열 ← 원문 열
  event_time: { from: timestamp, format: "%d/%b/%Y:%H:%M:%S %z" }
  actor_id:   { from: host, pii: hash }       # keep | hash | drop
  action:     { from: status }                # 요청형은 상태 코드
  object_id:  { from: request_path }
  attributes: [method, protocol, bytes]
identity:
  event_id: file_record                       # file_record | natural_key
  # natural_key: [invoice, line_no]          # 거래형에서 원본 키가 있을 때
quality:
  required: [event_time, object_id]
  allowed: { action: "^[1-5][0-9]{2}$" }
  quarantine_on: [missing_required, unparsable_time, out_of_range_time, disallowed_value]
  flag_on: [{ name: bytes_missing, when: "bytes == '-'" }]
  block_if_quarantine_ratio_over: 0.01        # 기존 품질 게이트와 같은 기준
session:
  mode: inactivity                            # provided | inactivity | none
  key: [actor_id]
  gap_minutes: 30
execution:
  batch:  { enabled: true, partition: day }
  stream: { enabled: false }                  # true면 window, allowed_lateness 필수
marts: [daily_activity, top_objects, action_ratio]
slack:
  llm_dimension_allowlist: [action]           # LLM에 값 목록을 보낼 차원 (17.10)
```

**검증 규칙 (실패하면 실행하지 않음)**
- 스키마 검사: 필수 키 누락, 알 수 없는 키, 잘못된 타입
- `log_type`별 필수 매핑
  - event: event_time, actor_id, action
  - request: event_time, action, object_id
  - transaction: event_time, actor_id, object_id, amount 또는 (quantity, unit_price)
- `marts`의 각 패턴이 그 `log_type`과 매핑된 열로 만들 수 있는지(17.8의 필수 열)
- `stream.enabled: true`인데 실시간을 지원하지 않는 패턴이 들어 있으면 거부
- `pii: keep`인 열이 `slack.llm_dimension_allowlist`에 있으면 거부
- 계약 파일의 sha256을 모든 run 기록에 남긴다. 계약을 바꾸면 새 버전이 되며, 이전 버전으로 게시한 결과는 덮어쓰지 않는다.

### 17.7 공통 이벤트 모델 (silver)
| 열 | 타입 | 내용 |
|---|---|---|
| `source_id` | text | 계약의 source_id |
| `event_id` | text(64) | `file_record`이면 sha256(원본 파일 SHA : 레코드 번호), `natural_key`이면 sha256(source_id : 키 값들). 기존 6.1 규칙과 같다 |
| `event_ts_utc`, `event_date` | timestamptz, date | UTC로 변환한 시각과 날짜 |
| `actor_id` | text, nullable | 계약의 pii 규칙 적용 후 값 |
| `session_key` | text, nullable | `provided`이면 원본, `inactivity`이면 생성 규칙의 결과, `none`이면 NULL |
| `action` | text | 행위(이벤트 종류, 상태 코드, 거래 유형) |
| `object_id` | text, nullable | 대상(상품, URL, 품목) |
| `amount`, `quantity` | numeric, nullable | 거래형 금액과 수량. 원문에서 Decimal로 바로 읽는다 |
| `attributes` | json | 계약의 attributes 열 원문 |
| `quality_flags` | text[] | 계약의 flag 결과 |
| `data_origin` | text | real / replay / fault_test (기존 규칙) |

- 해시와 대리 키는 **silver를 만드는 Python/Spark 단계에서** 계산해 열로 둔다. SQL 엔진의 직렬화에 의존하지 않기 위해서다(H3).
- 기존 REES46 silver는 이 모델의 확장으로 본다. 열을 매핑하는 뷰를 둘 뿐, 기존 테이블은 바꾸지 않는다.

### 17.8 마트 패턴 라이브러리
| 패턴 | 그레인 | 필수 열 | 지원 log_type | 실시간 | 생성되는 지표 예 |
|---|---|---|---|---|---|
| `daily_activity` | 날짜 | event_time | 모두 | ✅ (1분 창) | 이벤트 수, 활동 행위자 수 |
| `top_objects` | 날짜 × object | object_id | 모두 | ✅ (1분 창 상위 N) | 대상별 건수, 순위 |
| `action_ratio` | 날짜 × action | action | 모두 | ✅ | 행위별 비율(예: 404 비율, 구매 비율) |
| `session_summary` | 세션 | session_key | event, request(inactivity) | ❌ | 세션 수, 세션당 이벤트 수, 세션 길이 |
| `ordered_funnel` | 날짜 × 단계 | session_key, action, 계약의 funnel 단계 목록 | event | ❌ | 단계별 도달 수와 전환율. 기존 `mart_funnel_ordered` 규칙과 같다 |
| `daily_revenue` | 날짜 | amount 또는 quantity×unit_price | transaction | ✅ | 매출, 주문 수, 취소 금액 |
| `customer_summary` | 고객 | actor_id, amount | transaction | ❌ | 고객별 주문 수, 금액, 첫·마지막 주문일 |

- 패턴마다 Jinja 템플릿으로 된 dbt 모델 1개, dbt 검사(그레인 고유성, not null, real 외 혼입 0), 지표 정의를 함께 둔다.
- 패턴 SQL은 dbt의 크로스 DB 매크로로 쓴다. PostgreSQL과 BigQuery에서 같은 템플릿을 쓴다.
- **비율 지표는 반올림 규칙을 고정한다**: NUMERIC으로 계산하고 소수 6자리 반올림(제안값). 두 엔진의 결과 차이를 없애기 위해서다.
- 동점 처리는 항상 `event_id` 오름차순을 마지막 기준으로 둔다.
- 기존 REES46 마트(`mart_daily_kpi`, `mart_funnel_reach`, `mart_funnel_ordered`)는 이 패턴들의 첫 사례다. G0에서 같은 결과가 나오는지 대조한다.

### 17.9 Slack 상호작용
**연결**: Slack 무료 워크스페이스(기존 사용자 워크스페이스), Bolt for Python, **Socket Mode**. 앱 토큰과 봇 토큰은 `.env`(로컬)와 Secret Manager(클라우드)에 두고, 변수 이름으로만 다룬다. 공개 포트는 열지 않는다.

| 방식 | 입력 | 동작 | 단계 |
|---|---|---|---|
| **A 명령** | `/mart nasa_http action_ratio action=404 grain=day from=1995-07-01 to=1995-07-07` | 지표 목록에 정확히 일치하는 항목만 실행. 개발·시험용 | G3 |
| **B 메뉴** | `/mart` | Block Kit 선택 창: 소스 → 지표 → 차원 값 → 단위 → 기간 → [보기]. 선택지는 지표 목록에서 만든다 | G3 |
| **D 자연어+확인** | `@mart-bot nasa 404 추이` | LLM이 지표 목록 중 하나와 조건을 고른다 → 봇이 해석을 문장과 버튼으로 되묻는다 → [보기]를 누르면 B와 같은 경로로 실행. [조건 바꾸기]를 누르면 B 메뉴가 열린다 | G4 |

**응답 형식**
- 차트 PNG 1장(꺾은선 또는 막대)
- 요약: 템플릿 문장. 예: "요청 상태 비율 · 404 · 일별 · 1995-07-01~07-07 · 평균 1.2%"
- 정의 줄: 지표 이름과 버전, 계약 버전, 데이터 출처(`local` / `gcp`), 쿼리 해시
- 결과가 없으면 "해당 기간에 데이터가 없어요. 이 데이터의 기간은 …입니다"라고 답한다.

**실행 제한**
- DB는 읽기 전용 역할로 접속하고, 지표 목록이 만든 쿼리만 실행한다.
- 쿼리 시간 제한 10초, 결과 행 상한 1,000행(제안값). BigQuery는 `maximum_bytes_billed`를 건다.
- 허용한 채널에서만 응답한다.
- 상대 날짜는 그 소스의 데이터 마지막 날짜를 기준으로 해석하고, 해석 결과를 응답에 적는다.

### 17.10 LLM에 보내는 데이터 범위 (D 방식)
| 보냄 | 보내지 않음 |
|---|---|
| 사용자 질문 문장 | 데이터 행, 샘플 행 |
| 지표 이름·설명·단위, 차원 이름 | 쿼리 결과와 집계 숫자 |
| 소스별 데이터 기간 | 사용자 ID, IP·호스트, URL 원문, 세션 ID |
| 계약의 `llm_dimension_allowlist`에 있는 차원의 값 목록(개인정보 아님, 최대 200개, 값당 64자 이내, 제안값) | 허용 목록에 없는 차원의 값 |

- LLM은 정해진 JSON(`{source_id, metric, dimension_filters, grain, from, to}`)만 돌려준다. 봇은 그 값이 지표 목록에 실제로 있는지 코드로 다시 검사하고, 없으면 실행하지 않고 B 메뉴를 연다.
- 답 문장은 LLM이 아니라 템플릿으로 만든다.
- 사용할 LLM 서비스, 모델, 요청당 비용 상한, 요청·응답 기록의 보존 정책은 G4 착수 전에 정한다(17.18).

### 17.11 기능 명세와 수용 조건
| ID | 기능 | 수용 조건 |
|---|---|---|
| G-01 | 계약 검증 | 17.6 검증 규칙 위반을 사례마다 1건씩 넣으면 모두 실행 전에 거부되고, 위반 위치(키 경로)가 오류에 나온다 |
| G-02 | 원본 보존·결정적 ID | 같은 파일을 두 번 수집해도 event_id 집합이 같다. raw SHA가 바뀌지 않는다 |
| G-03 | 형식 리더 | csv, text_regex, xlsx 세 형식에서 원본 레코드 수 = bronze + 격리 |
| G-04 | 시간대 변환 | −0400 원문 시각이 UTC로 정확히 바뀐다(경계 시각 fixture 포함) |
| G-05 | 세션 생성 | `inactivity` 규칙의 fixture(29분, 30분, 31분 간격)에서 기대한 세션 수가 나온다 |
| G-06 | 마트 생성 | 계약의 marts 목록대로 모델과 검사가 생성되고, dbt 검사가 모두 통과해야 게시된다. 실패하면 직전 게시본이 유지된다 |
| G-07 | REES46 동등성 | 새 구조로 만든 10-01~10-03 마트가 기존 게시본과 행 단위로 같다(정렬 후 체크섬) |
| G-08 | 지표 목록 | 패턴마다 지표가 등록되고, MetricFlow 질의 결과가 마트 직접 집계와 같다 |
| G-09 | Slack A·B | 세 소스 각각에서 지표 2개 이상을 메뉴로 골라 차트와 요약을 받는다. 없는 지표는 거부한다 |
| G-10 | Slack D | 고정 질문 30개(제안값)로 해석 정답률을 기록한다. 확인 없이 실행되는 경우는 0이다. 지표 목록 밖의 값은 실행하지 않는다 |
| G-11 | 실시간 | stream을 켠 소스에서 실시간 지표가 같은 구간의 배치 결과와 같다(확정 창 기준). 실시간 지표는 "잠정"으로 표시된다 |
| G-12 | 클라우드 대조 | 17.14 대조 항목이 모두 일치하거나, 차이가 원인별로 기록된다 |
| G-13 | 2~3시간 데모 | 세 소스를 처음부터 끝까지 실행하는 시간을 기록한다. 목표를 넘으면 기간을 줄이고 기록한다 |

### 17.12 데이터 구조와 상태
- **소스 등록 상태**: `draft` → `validated` → `profiled` → `built`(후보 생성·검사 통과) → `published` → `registered`(지표 목록 반영). 실패하면 직전 상태에 머물고, 실패 사유를 남긴다.
- **기록 테이블** `ops.source_registry`: source_id, contract_sha256, log_type, 상태, 마지막 run_id, 게시 시각, 데이터 기간(최소·최대 날짜)
- **지표 목록 버전**: 계약 버전과 패턴 버전으로 정한다. Slack 응답에 버전을 표시한다.
- 실행 기록, 원자 게시, 재처리 규칙은 기존 9.3과 13.5를 그대로 따른다.

### 17.13 기술 구성
| 역할 | 선택 | 다른 후보 | 고른 이유 | 단점 |
|---|---|---|---|---|
| 소스 계약 | YAML + JSON Schema(pydantic) | TOML, 코드 설정 | 사람이 읽고 쓰기 쉽다. 검증 오류를 키 경로로 보여 줄 수 있다 | 들여쓰기 실수 → 스키마 검증으로 막는다 |
| 모델 생성 | Jinja 템플릿 → dbt 모델 | 마트마다 직접 작성, LLM 생성 | 결정적이고 검토할 수 있다. 패턴이 검증되면 소스가 늘어도 안전하다 | 패턴에 없는 마트는 만들 수 없다 |
| 지표 계층 | dbt MetricFlow(Apache 2.0) | 직접 만든 지표 YAML | PostgreSQL과 BigQuery를 모두 지원하고, 지표를 SQL로 컴파일해 준다. 실무에서 쓰는 semantic layer다 | 배울 도구가 하나 늘어난다. 착수 시 dbt 1.11과의 호환을 확인한다 |
| Slack 봇 | Bolt for Python + Socket Mode | HTTP Events API | 공개 엔드포인트 없이 동작한다 | 연결을 계속 유지해야 한다(클라우드는 최소 인스턴스 1) |
| 차트 | matplotlib PNG | Slack 밖 대시보드 서버(Superset, Metabase) | 사용자 요구가 "Slack에서 바로 보기"다. 추가 상시 서비스가 없다 | 대화형 탐색은 할 수 없다 |
| 자연어 해석 | 외부 LLM API(서비스는 G4 전에 결정) | 로컬 LLM | 장비 메모리 여유가 작다 | 비용과 외부 전송 → 17.10으로 제한한다 |

**클라우드 구성 (관리형, 사용자 결정)**. 범용화 단계에서는 8.3의 VM 중심 대응표 대신 아래 표를 쓴다.
| 로컬 | GCP 관리형 | 같은 결과를 만들기 위한 주의 |
|---|---|---|
| 로컬 lake + `lake_io` | Cloud Storage | rename이 없다. 포인터는 객체 세대 조건(`ifGenerationMatch`)으로 교체하는 `GcsBackend`를 구현하고 8.5 시험을 따로 통과시킨다 |
| Spark 배치 | Dataproc(Managed Service for Apache Spark) 서버리스 배치 | 같은 Spark 코드. 버전은 착수 시 맞춘다 |
| PostgreSQL + dbt | **BigQuery** + dbt-bigquery | 대리 키는 silver에서 계산(17.7). NUMERIC은 소수 9자리까지라 반올림 규칙을 고정한다. 원자 게시는 날짜 파티션 교체 또는 멀티 문장 트랜잭션으로 같은 계약을 따로 구현·시험한다. 샌드박스는 DML이 없어서 결제 계정이 필요하다 |
| Airflow | Cloud Composer | 같은 DAG 코드. 켜져 있는 동안 과금되므로 시험 시간에만 만든다 |
| Kafka + Spark Streaming | Managed Service for Apache Kafka + Dataproc 클러스터 | 지금의 offset·checkpoint·세대 규칙을 그대로 쓴다. 인증(SASL/OAUTHBEARER)과 커넥터 jar를 맞춘다 |
| Slack 봇 프로세스 | Cloud Run(최소 인스턴스 1) | Socket Mode 연결 유지. 로컬 봇과 동시에 붙지 않도록 봇 앱을 둘로 나눈다(`mart-bot-local`, `mart-bot-gcp`) |
| `.env` | Secret Manager + 최소 권한 서비스 계정 | — |
| — | Terraform(bootstrap / 실험 스택 분리, 8.4) | 실험 스택은 시험이 끝나면 `destroy`하고 잔여 자원 0을 확인한다 |

Pub/Sub + Dataflow는 offset 기반 검증을 다시 설계해야 해서 이번 범위에서 뺀다(17.15).

### 17.14 로컬 ↔ 클라우드 결과 대조
같은 계약 파일, 같은 입력 파일, 같은 코드 커밋으로 양쪽을 실행한 뒤 비교한다.
| 대조 항목 | 방법 |
|---|---|
| 계층별 행 수 | raw 레코드, bronze, silver, 격리, 마트별 |
| event_id 집합 | 정렬한 목록의 sha256 |
| 마트 내용 | 정해진 정규 형식(열 순서, 정렬 키, NUMERIC 자릿수, UTC 문자열)으로 내보낸 파일의 sha256 |
| 지표 질의 | 같은 지표·조건의 MetricFlow 결과 |
| Slack 응답 | 같은 메뉴 선택의 요약 숫자 |
| 실패 동작 | dbt 검사 실패를 주입했을 때 양쪽 모두 직전 게시본 유지 |

- 실행 시간과 비용은 비교 대상이 아니라 기록 대상이다.
- 차이가 나면 그대로 두지 않고 원인을 분류해 기록한다(직렬화, 타입, 정렬, 시간대, 게시 방식). 이 기록이 클라우드 단계의 주요 산출물이다.

### 17.15 보안·예외 처리
| 상황 | 처리 |
|---|---|
| 계약 검증 실패 | 실행하지 않고 오류 목록을 보여 준다 |
| 형식 파싱 실패 행 | 격리하고 사유를 남긴다. 격리 비율이 계약의 차단 기준을 넘으면 게시하지 않는다 |
| 개인정보 열 | 계약의 pii 규칙(hash/drop)을 bronze → silver 단계에서 적용한다. NASA 호스트는 hash가 기본이다 |
| Slack 권한 | 허용 채널만 응답한다. 토큰은 비밀값으로 관리한다 |
| LLM 해석 실패·이상 응답 | 실행하지 않고 B 메뉴를 연다. 프롬프트에 데이터 행을 넣지 않는다 |
| 쿼리 과다 | 시간 제한, 행 상한, BigQuery 처리량 상한 |
| 클라우드 비용 | 예산 알림, 시험 시간에만 자원 생성, 끝나면 `destroy`. 결제 연결과 예산은 사용자가 정한다 |
| 로컬·클라우드 봇 혼선 | 봇 앱을 둘로 나누고, 응답에 출처를 표시한다 |

### 17.16 MVP와 제외 범위
**MVP (로컬 배치 + Slack 메뉴)**: G0~G3. 세 소스, 패턴 7종, 지표 목록, Slack A·B.
**확장 (이번 범위 안, MVP 다음)**: G4 Slack 자연어+확인, G5 실시간(지원 패턴만), G6 GCP 관리형 이전과 결과 대조.
**제외**
- 측정·메트릭, 애플리케이션 텍스트 로그, 상태 변경 기록(CDC)
- LLM이 SQL을 직접 작성하는 방식
- LLM에 데이터 행이나 결과를 보내는 방식
- Slack 밖의 대시보드 서버
- Pub/Sub + Dataflow
- 패턴 라이브러리에 없는 임의의 마트
- 결과물의 외부 공개

### 17.17 개발 단계
| 단계 | 내용 | 통과 조건 | 실패 시 |
|---|---|---|---|
| G0 REES46 이전 | REES46을 소스 계약과 공통 모델로 옮기고, 기존 마트 3종을 패턴으로 다시 만든다 | G-07(10-01~10-03 기존 게시본과 행 단위 동일), 기존 dbt 검사 통과 | 차이의 원인을 고치기 전에는 G1로 가지 않는다 |
| G1 두 번째 소스 | NASA 로그: text_regex 리더, 시간대 변환, inactivity 세션, request 패턴 | G-01~G-06 | 패턴을 줄이고 기록 |
| G2 세 번째 소스 | Online Retail II: xlsx 리더, natural_key, transaction 패턴 | G-03, G-06, 취소 거래 처리 fixture | 기간 축소 |
| G3 지표·Slack 메뉴 | MetricFlow 지표 목록, Slack A·B, 차트 | G-08, G-09, G-13 | 지표 수를 줄임 |
| G4 Slack 자연어 | D 방식, LLM 범위 제한 | G-10 | B만으로 데모 |
| G5 실시간 | 계약의 stream 토글, 지원 패턴만, 기존 Kafka 경로 재사용 | G-11, 기존 5단계의 중복·누락 0 조건 | 실시간 지표 1개로 축소 |
| G6 GCP 관리형 | Terraform으로 17.13 구성, 같은 입력 실행, 대조 | G-12, 실험 스택 destroy 후 잔여 0, 비밀값·공개 포트 점검, 예산 상한 | 범위를 배치만으로 축소 |

- G6은 결제 계정과 예산을 사용자가 정한 뒤에만 시작한다.
- 6단계 분석(Q1~Q3)은 계속 보류다. Slack 지표는 기술 통계 조회이며, 분석 결론을 내리지 않는다.

### 17.18 검증·중단 기준
- G0의 동등성이 깨지면 범용화를 멈추고 원인부터 고친다. 기존 결과를 망가뜨리면서 범용화하지 않는다.
- 한 소스를 붙이는 데 패턴 라이브러리를 고쳐야 하는 일이 반복되면(같은 패턴을 두 번 이상 수정), 그 패턴을 소스 전용으로 내리고 범용 패턴에서 뺀다.
- 데모 실행 시간이 3시간을 넘으면 데이터 기간을 줄인다. 처리 로직을 건너뛰어 맞추지 않는다.
- G4 해석 정답률이 낮으면 자연어 기능을 확장하지 않고 B 메뉴 중심으로 데모한다. 정답률 기준은 G4 착수 전에 정한다.
- 클라우드 비용이 예산의 80%에 다가가면 실험 스택을 내린다.

### 17.19 착수 전 결정 사항
| # | 항목 | 상태 |
|---|---|---|
| 1 | 지원 로그 종류 | 확정: event, request, transaction |
| 2 | Slack 방식 | 확정: B 메뉴 → D 자연어+확인, 개발용 A |
| 3 | LLM 데이터 범위 | 확정: 지표 목록 + 허용 차원 값만, 답은 템플릿 |
| 4 | 클라우드 | 확정: 관리형(GCS, Dataproc, BigQuery, Composer, Managed Kafka, Cloud Run) |
| 5 | 착수 시점 | 확정: 축소 범위 로컬 0~5단계 완료 후 바로 |
| 6 | 결제 계정, 예산 상한, 지역 | G6 전에 사용자 확인 |
| 7 | LLM 서비스와 모델, 요청당 비용 상한 | G4 전에 결정 |
| 8 | MetricFlow와 현재 dbt 버전의 호환 | G3 착수 시 확인. 맞지 않으면 직접 만든 지표 YAML로 대체 |
| 9 | Slack 앱 생성(로컬용·클라우드용) | G3 착수 시 사용자 워크스페이스에서 만든다. 토큰은 사용자가 `.env`에 넣는다 |
| 10 | 데모 데이터 기간 | 제안값(17.4). G1·G2에서 실측 후 조정 |
| 11 | **Online Retail II 업무 정의** (기획 미명시였음) | **미확정. 사용자 결정 필요.** G2 구현은 아래 가정을 썼다(#138). ① InvoiceDate는 Europe/London 현지 시각으로 해석해 UTC로 변환 ② 매출은 Quantity×Price의 부호를 그대로 둔 순합계(취소는 음수로 차감) ③ 주문 수는 C 송장(취소)을 포함해 셈. 원자료가 보장한 사실은 아니며, 확정 내용이 다르면 G2 마트를 다시 만든다 |
| 12 | Slack 토큰 주입 방식 | G3 초안은 고정 `.env` 파일을 읽지 않고, 사용자가 관리하는 로컬 실행 코드가 토큰과 허용 채널을 주입한다(#139). 17.9의 "`.env`" 문구는 이 방식으로 갈음한다 |

### 17.21 진행 현황 (2026-11-27 기준)
근거는 각 PR 본문의 실행 보고다. 이 문서 작성 때 데이터를 다시 실행하지 않았다.

| 단계 | 상태 | 통과 조건 대비 | 근거 |
|---|---|---|---|
| G0 | ✅ 완료 | G-07 충족: 10-01~10-03의 일별 지표 6행, 도달·순서형 퍼널 각 3,292행이 기존 게시본과 정렬 후 전행·체크섬 일치. 해당 마트 dbt 검사 27건 통과 | PR #136 (`90e5c1e`) |
| G1 | ✅ 완료 | G-02(원본 SHA 보존, 결정적 ID), G-03(1,891,715 = 1,890,855 + 격리 860), G-04(UTC 날짜 경계), G-05(29/30/31분), G-06(모델 4·검사 24 통과, dbt 실패·포인터 교체 전 실패 시 직전본 유지) | PR #137 (`ba44139`) |
| G2 | ✅ 완료 (정의 미확정) | G-03(1,067,371행, 격리 0), G-06(모델 4·검사 24 통과). 순금액·취소 금액·고객 집계 Decimal 대조. 자연키 선택 기능은 소형 합성 입력으로만 확인 | PR #138 (`8e4078c`) |
| G3 | 🔄 초안 | G-08 부분 충족: 등록 지표 10개 모두 게시 마트 직접 집계와 행이 정확히 일치. NASA 3지표(이벤트 수, 404 비율, 활동 행위자 수)와 Online Retail II 5지표(순금액, 송장 수, 활동 고객 수, 취소 금액, 이벤트 수)는 각 7일(1995-07-01~07, 2009-12-01~07), REES46 2지표(활동 사용자 수, 세션 수)는 각 3일(2019-10-01~03, 기존 실측 재사용). 지표 패턴 요구 전체를 충족했다는 뜻은 아니며, 실제 DB 대조 건수만 적는다. G-09: 명령·메뉴·PNG·요약 로컬 실행, 이전 버전으로 실제 Slack 관측. 수정본 실제 Slack 재검증과 G-13 시간 기록은 남음 | 초안 PR #139, 후속 대조 기록 `g3-execution-005.json`(sha256 `ddf26d8b…`), REES46 대조 `g3-execution-002.json`(sha256 `6e62986f…`) |
| G4 | 🔄 초안 | G-10 중 "확인 없는 실행 0, 목록 밖 값 실행 0"을 대역 응답 30개로 확인. 해석 정답률은 실제 모델이 없어 측정 전 | 초안 PR #140 |
| G5 | ⬜ 미착수 | — | — |
| G6 | ⬜ 미착수 | — | — |

**알려진 한계**
- G0은 기존 마트 3종의 호환 구조다. 원본 재정제나 전체 검사 85건을 다시 돌린 결과가 아니다.
- G1의 NASA 리더는 고정 형식(common_log, latin-1, −0400)만 지원한다. 임의 정규식이나 시간대 전반을 지원하는 것은 아니다.
- G2의 업무 정의는 17.19 #11의 가정에 의존한다.
- 공통 패턴 7종 가운데 실제 데이터로 생성한 것은 소스별로 쓴 패턴뿐이다. 패턴 라이브러리 전체 검증은 아니다.
- BigQuery, 클라우드, 실시간은 아직 실행하지 않았다.

### 17.20 참고 자료
- [G1] NASA-HTTP 로그(형식, 기간, 크기, 재배포 조건, 이용 요청): https://ita.ee.lbl.gov/html/contrib/NASA-HTTP.html
- [G2] UCI Online Retail II(행 수, 열, CC BY 4.0): https://archive.ics.uci.edu/dataset/502/online-retail-ii
- [G3] dbt MetricFlow(Apache 2.0): https://github.com/dbt-labs/metricflow
- [G4] Slack Socket Mode와 Bolt: https://docs.slack.dev/apis/events-api/using-socket-mode
- [G5] Managed Service for Apache Kafka와 다른 GCP 서비스 연결: https://docs.cloud.google.com/managed-service-for-apache-kafka/docs/move-kafka-data
- [G6] Managed Kafka + Dataproc Spark Streaming 예제: https://codelabs.developers.google.com/codelabs/iot-data-processing-using-dataproc-and-managed-kafka
- 요금, 할당량, 버전 호환은 착수 시 공식 문서로 다시 확인한다.
