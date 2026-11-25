# 통합 기획서 v16.1 — 이커머스 행동 로그 데이터 플랫폼 구축 및 분석 프로젝트

> 학습·포트폴리오용 단일 상세 기획서 (v15: v14에 분할 실행 관리 계약(run ID 생애주기·활성화 진입 조건)과 측정 API 정식 의존성 추가)
> 문서 상태: 구현 기준선(v16.1, 2026-11-25). 0~2단계 완료, 3단계(Airflow)·4단계(Spark)·5단계(Kafka)는 병행 진행 중, 6단계(분석)는 미착수다. 정확한 현황은 13.4, 운영 방식은 13.5, 직전 판 원문은 `docs/history/plan-v16.md`.
> **v16 실행 범위 개정(사용자 직접 승인, 2026-11-23)**: Google Cloud 직전(로컬 MVP)까지 3일 경로에서 시간이 많이 드는 비필수 항목은 **구현도 시험도 하지 않는다.** 정확한 범위는 13.3이 정하며, 13.3과 다른 장이 충돌하면 13.3이 우선한다. 우회 불가 게이트(13.1)의 정확성·보안·중복/누락·게시 실패 보호는 그대로 둔다.
> 이 문서의 규모·성능·비용·일정 수치는 모두 제안값이며, 실제 측정 후 확정한다.
> 분석 장(10장)의 질문·지표·가설은 **분석 계획**이며 결과가 아니다.
> v1~v7 파일은 보존하며, 변경 내역은 부록 A(v1→v2), 부록 B(v2→v3), 부록 C(v3→v4), 부록 D(v4→v5), 부록 E(v5→v6), 부록 F(v6→v7), 부록 G(v7→v8), 부록 H(v8→v9), 부록 I(v9→v10), 부록 J(v10→v11), 부록 K(v11→v12), 부록 L(v12→v13), 부록 M(v13→v14), 부록 N(v14→v15)에 있다.
> 9.4 스트리밍 규칙은 순수 Python 논리 시뮬레이션(v6 기준 `sim/stream_sink_sim_v6.py`, `sim/mutation_check_v6.py`)으로 검산했다. 이는 설계 규칙의 논리 검산이며 Spark·Kafka·PostgreSQL 통합 실행 결과가 아니다.

---

## 0. 한눈에 보기

### 0.1 한 줄 정의
공개 이커머스 행동 로그(약 2억 8,500만 이벤트)를 수집하고, Spark로 원본 전체를 정제하며, Kafka로 실시간 이벤트를 흘려보내고, Airflow로 날짜 단위 배치를 돌려 데이터 웨어하우스에 스타 스키마 데이터마트를 만든 뒤, 그 마트로 **질문 정의 → 지표 정의 → 품질 확인 → 탐색 → 핵심 분석 → 검증 → 인사이트 → 보고**까지 수행한다. 로컬 MVP(분석 포함)를 먼저 완성한 뒤, 같은 플랫폼을 Google Cloud에 Docker와 Terraform으로 배포하는 것을 독립 확장 단계로 둔다.

### 0.2 학습 목표와 프로젝트 단계 대응

| 학습 목표 | 이 프로젝트에서 하는 일 | 단계 (13장) |
|---|---|---|
| SQL + Python | 수집 스크립트, 프로파일링, 품질 검사, 분석 쿼리 | 1, 6 |
| 데이터 모델링·DW 개념 | 레이어 설계, 스타 스키마, 그레인, 대리 키, SCD Type 2(연습용 상품 마스터), dbt 모델·테스트, 검증 후 게시 패턴 | 2 |
| Airflow 배치 파이프라인 | 날짜 단위 DAG, 재시도, backfill, 품질 게이트, 멱등성, 동시성 제어 | 3 |
| Spark 대용량 처리 | 원본 전체 날짜 분할·정제, 결함 주입 사본, 파티셔닝, 처리 기간별 성능 측정 | 4 |
| Kafka 스트리밍 | 재생기 → Kafka → Structured Streaming → 멱등 sink, 장애 주입 복구 실험 | 5 |
| 데이터 분석 | 지표 정의서, EDA, 퍼널·장바구니·카테고리·코호트·RFM·시간 분석, 검증, 인사이트 보고서, 대시보드 | 6 (10장) |
| 클라우드 + Docker/Terraform | bootstrap/실험 자원 분리, GCS·BigQuery·서버리스 Spark 배치·VM(스트리밍 포함), 이미지 배포, 비용 제한 장치 | 7 (확장) |

### 0.3 전체 아키텍처

```
                 ┌──────────────────────────── 로컬 (Docker Compose) ────────────────────────────┐
[REES46 공개 로그] │                                                                              │
 월별 CSV(.gz/.zip) ─▶ [수집: Python] ─▶ raw (로컬 lake 디렉터리, 원본 보존, 다운로드 기록)            │
                 │                       ▼                                                      │
                 │      [Python 단일 리더] 월 파일 → 레코드 번호·source_event_id → 중간 Parquet     │
                 │                       ▼                                                      │
                 │      [날짜 분할: 1~3단계 Python, 4단계부터 Spark] → 날짜별 bronze_real            │
                 │                       ├─▶ [결함 주입 사본] 일부 날짜 → bronze_fault_test (평가 전용) │
                 │                       ▼                                                      │
                 │      [Spark 정제·세션 귀속] silver_events (data_origin, quality_flags)           │
                 │                       │                                                      │
                 │  [재생기: real 시각 이동] ─▶ Kafka ─▶ [Structured Streaming] ─foreachBatch 멱등 upsert─▶          │
                 │                       │      stream_events / stream_quarantine / stream_metrics │
                 │                       ▼                                                      │
                 │      [DW] PostgreSQL: run별 스테이징 → dbt 변환·테스트 → 검증 통과 시 게시        │
                 │                       ▼                                                      │
                 │      [Airflow] 날짜 단위 DAG (max_active_runs=1, 공유 차원 직렬 갱신)            │
                 │                       ▼                                                      │
                 │      [분석] Jupyter(SQL+Python) → 보고서 / Metabase 대시보드                     │
                 └──────────────────────────────────────────────────────────────────────────────┘
                                         │ 7단계(확장): 로컬 MVP 완료 후 이전
                                         ▼
                 ┌──────────────────────────── Google Cloud (Terraform) ─────────────────────────┐
                 │ [bootstrap 스택] 상태 버킷·API 활성화·배포용 서비스 계정 (destroy 대상 아님)       │
                 │ [실험 스택] GCS(raw/lake/checkpoint) · 서버리스 Spark 배치 · BigQuery(DW)        │
                 │   · VM(Docker: Airflow, Kafka, 재생기, Spark Streaming, PostgreSQL serving,      │
                 │     Metabase; 상태는 영구 디스크)                                                │
                 │   · Artifact Registry · Secret Manager · 예산 알림 + 쿼리·작업 한도              │
                 └──────────────────────────────────────────────────────────────────────────────┘
```

---

## 1. 목적과 문제 가설

### 1.1 프로젝트 목적
본인의 데이터 엔지니어링·데이터 분석 역량을 늘리기 위해, 하나의 데이터셋을 처음부터 끝까지 다루며 현업 데이터 플랫폼의 핵심 구성요소를 직접 만들고, 운영하고, 그 결과로 분석까지 하는 경험을 쌓는다.

### 1.2 가상의 비즈니스 상황 (설정)
> 대형 온라인 종합몰의 운영팀이 “방문은 많은데 구매로 이어지지 않는 지점이 어디인지, 다시 구매하는 고객은 어떤 특징이 있는지, 어떤 카테고리에 집중해야 하는지”를 알고 싶어 한다.

분석 연습을 위한 가정이며, 실제 상점의 의사결정에 쓰이는 결과가 아니다.

### 1.3 학습 가설 (검증 대상)
- CSV를 Parquet로 바꾸고 날짜 파티셔닝을 적용하면 같은 질의에서 읽는 데이터 양과 시간이 줄어든다.
- 처리 기간을 단계적으로 늘리면(1일 → 7일 → 1개월 → 여러 달) 로컬 Spark에서 어느 지점부터 메모리·셔플·디스크가 병목이 된다.
- 결함을 일부러 주입하고 정답 목록(manifest)을 남기면 정제 로직의 정밀도·재현율을 측정할 수 있다.
- 스트리밍에서 중복 전달·늦은 도착을 sink 설계(멱등 키)와 명시적 격리 규칙으로 통제할 수 있다.
- 클라우드 이전 시 처리 시간과 비용의 균형을 측정으로 설명할 수 있다.

---

## 2. 현실적인 한계

### 2.1 증강을 하지 않는 이유와 데이터 구분
- **규모를 키우기 위한 복제(증강)는 하지 않는다.** 원본은 약 2억 8,500만 이벤트이고 월 CSV 하나가 9GB 안팎(디스크 기준)이다. 디스크 파일 크기와 실행 중 메모리 사용량은 같은 수치가 아니지만, 파싱·셔플과 함께 도는 서비스들의 메모리까지 생각하면 전체를 한 번에 올리는 방식은 맞지 않는다. 그래서 원본 전체를 분산·단계적으로 처리하는 것만으로 대용량 처리 학습에 충분하다. 합성으로 규모를 키우는 실험이 필요해지면 확장 과제로 따로 기획한다.
- 원래 증강이 맡던 두 목적은 다음으로 대체한다.
  - **정제 규칙 검증 → 결함 주입 사본**(9.1): 일부 날짜의 real 데이터를 복사해 결함을 넣고 정답 목록(manifest)을 남긴다. 실제 데이터에는 “정답”이 없어서 정밀도·재현율을 재려면 필요하다.
  - **스트리밍 입력 → 실데이터 재생**(4.3, 9.4): real 이벤트를 원래 간격 그대로 현재 시각으로 옮겨 Kafka에 보낸다.
- 두 파생 데이터는 새로운 고객 행동을 만들지 않으며, **모든 비즈니스 분석은 real 데이터로만** 한다.
- `data_origin` 값은 `real` / `fault_test`(결함 주입 사본) / `replay`(재생)이다. 결함 사본은 별도 경로에만 두고 DW에 적재하지 않으며, 재생 결과는 운영 모니터링용 serving 테이블에만 둔다. 분석용 마트는 real만 담는다.
- 용어 구분: **증강**은 데이터 양을 늘리는 것이고, 9.3의 **증분 게시**는 바뀐 범위만 다시 계산해 교체하는 방식이다. 이 문서에서 증강은 쓰지 않고 증분 게시는 그대로 쓴다.

### 2.2 데이터의 한계
- 데이터: REES46 Marketing Platform이 공개한 대형 멀티 카테고리 온라인 스토어 행동 로그. 2019년 10월 ~ 2020년 4월, 약 2억 8,500만 이벤트로 안내되어 있다. [1]
- 안내된 이벤트 유형: view, cart, remove_from_cart, purchase. 컬럼: event_time(UTC), event_type, product_id, category_id, category_code, brand, price, user_id, user_session. [1] **월별 파일마다 실제 허용값이 같은지 1단계에서 확인**하고, 다르면 해당 월의 해석 방식을 따로 정한다.
- category_code와 brand는 비어 있을 수 있다. [1]
- 한 세션에 purchase가 여러 개 있어도 하나의 주문으로 본다는 제공자 설명이 있다. [1] 이 규칙도 1단계 프로파일링으로 데이터와 모순이 없는지 확인한다.
- **원본에는 이벤트 고유 ID가 없다.** 같은 시각·상품·가격의 행이 실제로 별개 이벤트인지 수집 중복인지 구분할 수 없으므로, 내용이 같은 행을 자동 삭제하지 않는다(7.1).
- **상품 속성의 변경 이력(유효 기간)이 없다.** 이벤트마다 가격이 다른 것은 할인 등 맥락 차이일 수 있으므로, 이 데이터만으로 상품 마스터의 SCD2를 재구성할 수 있다고 가정하지 않는다(6.2).
- **없는 정보:** 실결제 금액, 할인, 배송비, 반품·취소, 실제 구매 수량, 고객 속성, 유입 경로. price 합계는 **‘구매 이벤트 가격 합계(근사 구매액)’** 로만 표현한다.
- 한 상점의 7개월 데이터이며 관찰 데이터이므로 일반화·인과 주장을 하지 않는다.
- 이용 시 출처(데이터 페이지와 REES46) 표기가 필요하다고 안내되어 있다. [1]

### 2.3 장비 한계
- 2026-11-18 확인 기록: CPU 8코어, 메모리 약 15GiB, 여유 디스크 약 948GB, Docker·Java 미설치. **착수 시 다시 측정**한다.
- Kaggle 기준 2019년 11월 CSV 하나가 9.01GB다. [1]
- Docker Compose profile은 실행 서비스를 나누는 수단일 뿐 메모리 예산이 아니다. 스트리밍 단계는 Kafka·Spark·스토리지·sink가 동시에 필요하므로, **서비스별 메모리 한도와 실측 최대 사용량을 0·4·5단계 게이트에서 기록**한다(M1 반영).
- 로컬 PostgreSQL 이벤트 단위 적재는 **하루치부터 시작**해 실측 후 기간을 늘린다. 전체 기간의 이벤트 단위 DW는 클라우드(BigQuery) 확장 단계에서 다룬다.
- 전체 데이터를 pandas로 한 번에 읽거나 Spark에서 무제한 `collect()`를 하지 않는다.
- 로컬 lake 디렉터리는 WSL 리눅스 파일시스템(ext4) 안에 둔다. Windows 드라이브(`/mnt/c` 등)를 거치면 파일 입출력이 크게 느려질 수 있다(착수 시 측정).

### 2.4 클라우드 비용·계정 한계
- 클라우드 단계는 결제 계정이 필요하고 비용이 발생할 수 있다. 요금은 이 문서에서 확정하지 않으며 착수 전 공식 가격으로 예산 상한을 정한다.
- BigQuery 샌드박스는 저장 공간 평생 10GiB(삭제해도 환원 안 됨), DML·스트리밍 등 미지원이다. [2]
- **예산 알림은 작업을 자동으로 멈추지 않는다.** 비용 통제는 쿼리당 처리량 한도, 작업 실행 시간·동시성·재시도 상한, 종료 절차로 한다(8.3, 11.3). 일부 서비스의 지출 상한 기능은 지원 범위·조건을 착수 시 공식 문서로 별도 확인한다. [4]

### 2.5 범위 한계
- 학습 범위가 넓으므로 **로컬 MVP(분석 포함) 완성을 1차 목표**로 하고 클라우드는 독립 확장으로 둔다.
- Kubernetes, 머신러닝 모델, 다중 클라우드는 제외한다.

---

## 3. 대상 사용자와 결과물 소비자

| 역할 | 누구 | 필요한 것 |
|---|---|---|
| 개발자·운영자·분석가 | 본인 | 전 과정 구현·운영·분석 경험, 단계별 기록 |
| 결과물 검토자 | 데이터 엔지니어·분석가 채용 담당자, 현업 엔지니어 (가정) | README, 아키텍처·데이터 모델 그림, 품질·성능 근거, 분석 보고서 |
| 가상의 이해관계자 | 온라인몰 운영·상품 담당자 (설정) | 퍼널 이탈, 재구매, 카테고리 성과에 대한 근거 있는 답과 제안 |

---

## 4. 전체 작업 흐름

### 4.1 데이터 흐름 (요청하신 순서 유지)
1. **수집**: 월별 원본 파일 다운로드, 크기·자체 계산 해시·다운로드 출처·시각 기록.
2. **원본 보존**: raw 저장소에 그대로 보관(수정 금지).
3. **레코드 번호 부여·날짜 분할 적재**: 단일 Python 스트리밍 리더가 월 압축 CSV를 한 번 읽어 논리 레코드 번호와 `source_event_id`를 붙인 중간 Parquet를 만든다(6.1). 이 중간 파일을 `event_date`(UTC) 파티션의 bronze_real로 나누는 작업은 1~3단계에서는 Python(DuckDB 등 단일 프로세스 도구 가능), 4단계부터는 Spark로 수행한다.
4. **결함 주입 사본(평가용)**: 일부 날짜의 bronze_real을 복사해 결함을 넣은 `bronze_fault_test`와 정답 manifest를 만든다(9.1). 양을 늘리는 증강은 하지 않는다(2.1).
5. **정제·세션 귀속**: real에 정제 규칙을 적용해 silver_events를 만든다. 결함 사본에도 **같은 정제 코드**를 적용하되 결과는 별도 경로에 두고 평가에만 쓴다. 세션은 **세션 시작 시각의 UTC 날짜**에 귀속한다(4.4).
6. **스트리밍(병행)**: 재생기가 real 이벤트를 현재 시각으로 옮겨 Kafka로 보내고, Structured Streaming이 9.4의 최종 트랜잭션으로 결과 테이블에 쓴다.
7. **데이터마트**: run별 스테이징에 적재 → dbt 변환·테스트 → 통과 시 게시(4.2).
8. **분석·인사이트**: real 마트로 분석 질문에 답하고 보고서·대시보드 작성.
9. **운영**: Airflow가 3~7을 날짜 단위로 실행한다.
10. **배포(확장)**: 로컬 MVP 완료 후 Google Cloud로 이전.

### 4.2 날짜 단위 배치 시나리오
과거 데이터이므로 Airflow 논리 날짜(2019-10-01, 10-02, …)를 하루씩 진행시키는 시뮬레이션으로 운영한다. 날짜 D 실행은 **D의 이벤트를 처리하고, 그 결과 영향을 받는 세션·날짜 전체를 다시 계산해 한 번에 검증·게시**한다(4.4, 9.3).
```
check_bronze_partition(D) → spark_clean_silver(D)
 → quality_gate_silver(D)
 → compute_affected(D)        # 이전 게시본 D 세션 ∪ 새 후보 세션 ∪ 상태 전이 세션 → affected_sessions/users/products/dates (4.4)
 → build_candidate(run_id)    # 9.3 테이블별 교체 계약에 따라 후보 행과 삭제 대상 키 목록을 따로 생성
 → dbt_test(run_id)           # 후보 + (게시본 − 교체 대상) 기준의 전역 무결성 검사 포함
 → quality_gate_marts(run_id)
 → publish(run_id)            # 삭제 대상 키 목록으로 지우고 후보 행 삽입 + session_index 갱신을 한 트랜잭션에서 (9.3)
 → notify
```
- 적재 범위의 마지막 날짜 실행이 끝나거나 과거 날짜를 재처리한 뒤에는 `rebuild_period_marts`(기간 전체 마트의 검증 후 전체 교체, 9.3)를 실행한다.
- 월 파일 → 날짜 분할은 월마다 한 번 실행하는 별도 DAG(`monthly_split`)로 둔다.
- 결함 주입 평가는 수동 실행 DAG `fault_eval`로 둔다: `inject_faults(D)` → `clean_fault_test(D)`(daily와 같은 정제 함수, 실행 모드 `fault_test`) → `evaluate_faults(D)`(정밀도·재현율 리포트). 쓰기 범위와 차단 규칙은 9.1을 따른다. DW에는 적재하지 않는다.
- 게이트 실패 시 게시하지 않으므로 직전 게시본이 그대로 유지된다. live 게시본의 차원·팩트는 검증 전에 수정하지 않는다.
- 실행 순서: `max_active_runs=1`, `catchup=True`, 세션·차원 관련 태스크 `depends_on_past=True`로 날짜 오름차순 실행을 강제한다(DAG 설정과 backfill 절차 양쪽에 명시).

### 4.3 실시간 시나리오
재생기는 bronze_real의 지정 구간(예: 특정 날짜)을 읽어 Kafka에 보낸다. 재생 방식은 두 모드로 나누며, 한 실행 세대에는 한 모드만 쓴다.

| 모드 | 전송 일정 | 재생 이벤트 시각 | 용도 |
|---|---|---|---|
| `interval` (기본) | 원래 이벤트 간격을 배속 s로 줄여 보냄(s = 1이면 원래 속도) | `T0 + (원래 시각 − t0) / s` (T0 = 재생 시작 시각, t0 = 구간 첫 이벤트 시각). 전송 일정과 같은 기준이라 정상 이벤트가 future로 분류되지 않는다 | 정확성 시험, 실시간 지표 |
| `rate` | 초당 고정 건수 | 해당 메시지의 **예정 전송 시각** | 처리량·부하 시험(정확성 판정 대상 아님) |

- 두 모드 모두 원래 이벤트 시각을 별도 필드로 함께 보낸다. 모드, s, T0, t0, 대상 구간은 **세대 manifest**에 고정 기록한다.
- 정확성 시험은 의도적 재전송·지연·미래 시각·깨진 메시지를 정해진 비율로 섞고 manifest에 기록한다. 지연·미래 시각 결함은 위 변환 시각 기준으로 만든다.
- Structured Streaming은 1분 창 이벤트 수, 장바구니·구매 수, 인기 카테고리를 계산한다. 이 지표는 **운영 모니터링 연습용(replay, 시각 이동 데이터)** 임을 화면에 표시하며 비즈니스 분석에 쓰지 않는다.

### 4.4 날짜 경계와 누적 속성 규칙
- 모든 날짜는 **UTC** 기준이다. 이벤트 파티션 키 `event_date`와 세션 귀속일 `session_start_date`(세션 첫 이벤트의 UTC 날짜)를 **별도 컬럼**으로 둔다.
- `user_session`이 사용자 간에도 고유한지 1단계에서 확인한다. 고유하지 않으면 세션 키를 `(user_id, user_session)` 복합 키로 쓴다.
- **세션 인덱스** `ops.session_index(session_key, session_start_date, first_event_ts, last_event_ts, last_event_date, status)`를 누적 관리한다. D 처리 시 D 파티션의 세션 키로 인덱스를 조회해, D−1 이전에 시작한 세션의 귀속일을 올바르게 찾는다.
- **영향 범위** (V3-H1 반영)
  - `affected_sessions` = ① **이전 게시본의 D 이벤트에 연결된 세션**(재처리 시 사라질 수 있는 세션 포함) ∪ ② 새 D 후보 이벤트의 세션 ∪ ③ **D 처리로 상태가 바뀌는 세션**(`open → final`, `open → incomplete_at_boundary`, `final → open` 재개방). ③은 이벤트가 없어도 `session_index`만으로 계산한다. 첫 실행에서는 ①이 비어 있다.
  - `affected_users`·`affected_products`는 affected_sessions에 대해 **이전 게시본과 새 후보 양쪽**의 사용자·상품을 합친다. `affected_dates` = 양쪽의 `session_start_date` 집합 ∪ {D}.
  - 재계산 결과 세션의 이벤트가 하나도 남지 않으면(모두 격리·제거) 그 세션은 **삭제만** 한다. 팩트·주문·주문상품·session_index 행이 지워지고, 사용자·상품 누적 속성과 해당 날짜 마트가 다시 계산된다.
  - 영향받은 세션은 인덱스의 `session_start_date`~D 파티션에서 해당 세션 이벤트를 모두 읽어 다시 계산한다. 상태만 바뀐 세션도 팩트의 상태 컬럼과 그 날짜의 마트를 다시 계산한다.
  - `session_index` 갱신은 **게시 트랜잭션 안에서** 한다(9.3). 게시 실패 시 인덱스는 이전 상태로 남고, 인덱스가 손상되면 silver 전체에서 다시 만들 수 있다(`rebuild_session_index` 태스크).
- **세션 상태**
  - `open`: 마지막 이벤트 날짜 이후 처리된 날짜가 K일 미만(이어질 수 있음).
  - `final`: 마지막 이벤트 날짜 이후 **K일**(1단계에서 세션 내부의 최대 무이벤트 일수 분포를 보고 정함, 제안 1일)이 처리되었고 그 기간에 이벤트가 없음. 이는 **처리 시점 기준 잠정 완결**이다.
  - 재개방: `final` 세션에 새 이벤트가 나타나면 `open`으로 되돌리고 다시 계산하며 `reopened_after_final` 플래그와 건수를 품질 리포트에 남긴다. 재개방 건수가 많으면 K를 늘린다.
  - `incomplete_at_boundary`: 적재 범위의 마지막 날짜(예: MVP에서 10월만 적재하면 10-31)까지 처리했는데 아직 `open`인 세션. 마지막 날짜 처리 run에서 일괄 전환한다. 다음 달을 적재하면 다시 `open`으로 돌아가 정상 규칙을 따른다.
  - 1단계에서 측정한 세션 최대 지속 시간을 넘는 세션은 `long_session` 플래그를 추가한다.
- **분석 포함 정책**: 세션·주문 기반 비율 지표의 기본값은 `final` 세션만 사용한다. `open`·`incomplete_at_boundary` 포함 결과는 민감도 분석으로만 보고한다.
- 사용자 첫 관측일·첫 구매일은 **누적 이력**(게시본 + 후보)으로 갱신한다. 과거 날짜를 다시 처리하면 그 날짜 이후 날짜를 다시 실행한다(`depends_on_past`로 순서 보장).
- 관측 종료 시각 `observation_end`는 **배타적 종료 시각**으로, “1단계에서 데이터 완전성이 확인된 마지막 UTC 날짜의 **다음 날 00:00 UTC**”다. 관측 구간은 `[관측 시작, observation_end)`이며 모든 완전 관측 조건과 RFM 기준 시각이 이 값을 쓴다.
- 필수 시험: 전날 시작 후 다음 날 이벤트 없음, 하루 비운 뒤 재등장, 월말 경계, 상태 변경 run 실패 후 재실행, **D에만 있던 구매 세션 전체가 재처리로 격리되는 경우**(이벤트·세션·주문·인덱스·사용자 속성·마트가 함께 정리되는지).

## 5. 화면 및 상호작용

명령·화면 이름은 제안이다.

### 5.1 명령줄
| 명령 (제안) | 동작 |
|---|---|
| `make up PROFILE=db\|batch\|stream\|orchestration\|bi` / `make down` / `make status` | 단계별 서비스 실행·종료·자원 상태 |
| `python -m ingest --month 2019-10` | 수집·기록 |
| `spark-submit jobs/split_month.py --month 2019-10` | 월 파일 → 날짜별 bronze, source_event_id 부여 |
| `spark-submit jobs/inject_faults.py --date ... --seed 42 --faults default` | 결함 주입 사본 + manifest 생성(9.1) |
| `spark-submit jobs/clean_silver.py --date ...` | 정제·세션 귀속 |
| `python -m replay --date 2019-10-05 --mode interval --speed 10 --faults late:2%,dup:1%` / `--mode rate --rate 2000/s --duration 20m` | 스트리밍 재생, 모드는 4.3 (수치는 예시) |
| `python -m chaos --point after_sink_commit` | 지정 지점 장애 주입(9.4) |
| `dbt build --target local` / `--target gcp` | 마트 빌드·테스트 |
| `make bench RANGES=1d,7d,1m` | 처리 기간별 성능 측정 |
| `terraform -chdir=infra/bootstrap apply` / `infra/envs/dev plan·apply·destroy` | 클라우드 자원 관리 |

### 5.2 운영 화면
| 화면 | 확인 내용 |
|---|---|
| Airflow UI | DAG 실행 이력, 실패 태스크, backfill 진행, 게시 여부 |
| Spark UI | 단계별 시간, 셔플 크기, 파티션 수, 스트리밍 마이크로배치 지연 |
| Kafka (CLI 또는 경량 UI) | 토픽 메시지 수, 소비 지연 |
| 로컬 디렉터리(`du`, 파일 목록 스크립트) / GCS 콘솔 | 계층별 용량, 파일 수 |
| dbt docs | 모델 계보, 컬럼 정의, 테스트 |

### 5.3 리포트
- **품질 리포트**: 계층별 행 수 변화, 사유별 격리·플래그 건수, 결측률, 결함 유형별 정밀도·재현율.
- **결함 주입 평가 리포트**: 결함 유형별 정밀도·재현율, 정상 행 오격리율(10.9).
- **성능 리포트**: 측정 조건을 포함한 처리 기간별 처리 시간·메모리·디스크(9.2).
- **스트리밍 리포트**: 전송 건 분류표(9.4), 장애 주입 지점별 복구 결과.
- **분석 보고서**: 10장 흐름에 따른 결과와 인사이트 카드.

### 5.4 대시보드 (Metabase 제안)
| 페이지 | 대상 | 데이터 범위 |
|---|---|---|
| 1. 비즈니스 개요 | 운영팀 | real |
| 2. 퍼널·장바구니 이탈 | 운영팀 | real |
| 3. 카테고리·브랜드·가격대 | 상품 담당 | real |
| 4. 고객 재구매·코호트·RFM | 운영팀 | real |
| 5. 실시간 모니터링 | 엔지니어 | replay (명시) |
| 6. 데이터 품질·파이프라인 상태 | 엔지니어 | 운영 메타데이터 |
| 7. 성능·비용 | 엔지니어 | 측정 결과 |

비즈니스 페이지(1~4)는 real 마트만 연결한다.

---

## 6. 데이터 모델링과 DW 설계

### 6.1 이벤트 식별자 (H1 반영)
- **원본 레코드 번호**: 월 압축 CSV를 단일 Python 스트리밍 리더(gzip 또는 zip + csv 모듈, 압축 해제 파일을 디스크에 따로 만들지 않음)로 처음부터 끝까지 한 번 읽으며, 헤더를 제외한 **논리 CSV 레코드 번호**(1부터, 따옴표 안 줄바꿈이 있어도 레코드 단위)를 부여해 중간 Parquet 조각으로 쓴다. 이후 Spark는 이 조각을 읽는다. 분산 읽기에서 행 번호를 만들지 않는다.
- **압축 형식 계약 (v9)**: ZIP64를 지원해야 한다(10월 멤버 비압축 약 5.67GB). 날짜별 결과는 CRC 확인이 끝날 때까지 staging에만 두고 게시하지 않는다. 멤버 메타데이터 크기·실제 읽은 비압축 바이트·출력량·가용 디스크에 상한 점검을 두고 초과 시 미게시 실패한다(상한은 실제 월 규모로 정함). 허용 형식은 `.csv.gz`(gzip 단일 스트림)와 `.zip`(**멤버 정확히 1개**, 이름이 디렉터리 구분자·`..` 없는 `*.csv`, 암호화 없음)이다. 원본은 받은 바이트 그대로 raw에 보존하고 재압축하지 않는다. ZIP은 멤버를 스트리밍으로 끝까지 읽어 CRC 검증까지 성공해야 하며, 멤버가 0개·2개 이상·경로 포함·CRC 불일치·읽기 도중 종료면 그 입력 전체를 실패시키고 아무것도 게시하지 않는다. 다운로드 기록에 컨테이너 형식, 멤버 이름, 멤버 압축 해제 크기, 멤버 CRC를 남긴다.
- `source_file_id` = 자체 계산한 원본 파일 SHA-256(**raw에 보존한 압축 컨테이너 바이트 전체** 기준. ZIP이면 .zip 파일, gzip이면 .gz 파일. 내부 CSV 기준이 아님). 직렬화는 `sha256(utf8(f"{source_file_id}:{source_record_no}"))` 소문자 hex 64자. `source_event_id` = `hash(source_file_id, source_record_no)`. 같은 파일을 다시 수집해도 같은 값이 나온다. 해시가 다른 파일이 들어오면 별도 버전으로 기록하고 재적재 여부를 사람이 결정한다.
- 결함 주입 사본과 재생 메시지는 **원본의 `source_event_id`를 그대로 쓴다.** 새 이벤트를 만들지 않으므로 별도 합성 ID가 필요 없다. 결함 사본은 `fault_batch_id`(9.1)로, 재생은 실행 세대(9.4)로 구분한다. 한 실행 세대에서 같은 원본 구간을 두 번 재생하지 않는다.
- 결함 사본·재생에 주입한 **의도적 중복(재전송)** 은 같은 ID를 유지한다. ID 기준 중복 제거는 주입 중복만 제거하고, 내용이 같은 별개 이벤트는 보존한다.
- 내용이 완전히 같은 원본 행은 삭제하지 않고 `quality_flags`에 `content_duplicate_suspect`를 남긴다(10.6 민감도 분석).
- **스트리밍 수신 레코드 키**는 이벤트 ID와 별도로 Kafka `(topic, partition, offset)`를 쓴다(9.4).

### 6.1a bronze 날짜 분할 계약 (v11, 1단계)
분할은 원본 값을 바꾸지 않고, 날짜 판정용 `event_date`(UTC)만 파생한다. 값 정제·관측 기간 밖 처리는 silver(7.1)에서 한다.

**판정 순서** (먼저 걸린 것 하나만 적용)
1. **입력 전체 실패**(아무것도 게시하지 않음): 압축 계약 위반(6.1), 레코드 경계를 확정할 수 없는 CSV 구조 파손, 헤더가 원본 9개 열 이름·순서(`event_time, event_type, product_id, category_id, category_code, brand, price, user_id, user_session`)와 다름.
2. `column_count_mismatch`: 레코드의 필드 수가 9가 아님.
3. `event_time_missing`: `event_time`이 빈 문자열.
4. `event_time_unparseable`: `event_time`이 정확히 `YYYY-MM-DD HH:MM:SS UTC`(ASCII 숫자만, `re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2} UTC")`)가 아니거나, 형식은 맞지만 실제 달력·시각이 아님(예: 2019-02-30, 25:00:00). 앞뒤 공백도 실패로 본다(원본을 다듬지 않음).
5. 나머지 → `bronze_real`의 `event_date=<UTC 날짜>` 파티션. 그 달 밖의 날짜도 그대로 해당 날짜 파티션에 둔다.

**격리 출력** `quarantine_bronze_split`, 파티션 `source_file_id=<hex64>`. 행마다 `source_file_id`, `source_record_no`, `source_event_id`, 원본 필드 문자열 목록(필드 수 그대로), `field_count`, `reason_code`, `detected_stage='bronze_split'`, `run_id`를 둔다. 같은 파일 재처리는 같은 파티션의 새 버전이다.

**출력 물리 스키마 (v13, Parquet)**
| 데이터셋 | 열 | 타입 | 규칙 |
|---|---|---|---|
| `bronze_real` | `event_time, event_type, product_id, category_id, category_code, brand, price, user_id, user_session` | string, null 불가 | 원본 문자열 그대로. 빈 값은 빈 문자열 `""`로 두고 null로 바꾸지 않는다(빈 값→결측 해석은 silver) |
| | `source_file_id` | string, null 불가 | 소문자 hex 64자 |
| | `source_record_no` | int64, null 불가 | 1부터 |
| | `source_event_id` | string, null 불가 | 소문자 hex 64자 |
| | `event_date` | **date32(Parquet DATE)**, null 불가 | `event_time`에서 파생한 UTC 날짜. 행의 값은 파티션 이름 `event_date=YYYY-MM-DD`와 같아야 한다(시험) |
| `quarantine_bronze_split` | `source_file_id`, `source_record_no`, `source_event_id` | 위와 같음 | |
| | `raw_fields` | list\<string\>, 목록·원소 null 불가 | 원본 필드 문자열을 필드 수 그대로 |
| | `field_count` | int64, null 불가 | `len(raw_fields)`와 같아야 한다(시험) |
| | `reason_code`, `detected_stage`, `run_id` | string, null 불가 | `reason_code`는 6.1a 판정 순서의 세 값 중 하나, `detected_stage='bronze_split'` |
열 이름·순서·타입은 고정하고, 쓰기 전 스키마 일치를 검사한다. 원본 9열을 string으로 두는 이유는 bronze에서 값 변환을 하지 않기 위해서다(타입 변환은 silver).

**게시와 활성 run 스냅샷 (v12)**
분할 결과는 날짜 파티션 여러 개라 한 번에 원자적으로 게시할 수 없다. 그래서 후속 단계가 읽는 단위를 "파티션 포인터"가 아니라 **원본 파일별 활성 run 스냅샷**으로 둔다.
- **run manifest (불변)**: 한 분할 run이 만든 정확한 결과 목록. `run_id`, `source_file_id`, 파티션별(`bronze_real`의 날짜, `quarantine_bronze_split`) `dataset·partition·version`과 파일 목록·행 수·sha256, 격리 행 수, 원본 레코드 수, 합계 검증 결과. 한 번 쓰면 바꾸지 않는다(이미 있으면 쓰기 실패).
- **활성 포인터**: `source_file_id`마다 하나. 지금 후속 단계가 쓸 run manifest를 가리킨다. 임시 파일 작성 → flush·fsync → rename으로 교체한다. 이전 run manifest는 이력이며 후속 단계에 합산하지 않는다.
- 두 메타데이터는 `lake_io`의 예약 메타데이터 API로만 읽고 쓴다(호출자가 파일을 직접 쓰지 않음). 쓰기는 `real` 정책의 분할 실행만 가능하고, `maintenance` 정책은 이를 만들거나 바꾸지 못한다. `run_id`는 재사용하지 않는다.
- **읽기**: `bronze_real`·`quarantine_bronze_split`의 후속 독자는 파티션 포인터(`reading()`)로 읽지 않고, 활성 포인터 → run manifest → 그 안의 **정확한 버전을 지정해 pin**한 뒤, 활성 포인터가 그대로인지 다시 확인한다(바뀌었으면 pin을 풀고 다시 시도). 그래서 새 run이 일부 파티션만 바꾸고 중단돼도 독자는 직전 활성 run만 읽는다. 새 run 결과에서 어떤 날짜가 0건이면 그 날짜는 새 run manifest에 없으므로 이전 결과가 섞이지 않는다.
- **정리 보호**: cleanup은 (파티션 잠금 아래에서) 현재 파티션 포인터와 모든 활성 포인터가 가리키는 run manifest의 버전 → pin 순으로 읽어 보호한다(조회 실패 시 동작은 아래 "후보 보호"). 기존 보호(현재 포인터, 보존 기간 내 직전 버전, pin, tombstone)는 그대로다. 활성 포인터는 이전 run으로 되돌아가지 않으므로 8.5의 pin 재확인 논증이 그대로 성립한다.

**실행 직렬화와 날짜 소유 규칙 (1단계)**
- 모든 bronze 분할 run은 공유 PostgreSQL advisory lock(`bronze_split`, 전용 autocommit 연결)을 잡는다. 잠금 범위는 **최종 소유권 검사 → 모든 파티션 게시 → run manifest 기록 → 활성 포인터 교체**까지다. 파티션 잠금은 아래 "후보 보호"대로 첫 게시 전에 전부 잡고 활성화까지 유지하며, 획득 순서는 항상 `bronze_split` → 파티션 잠금(사전순)이다. DAG 동시 실행 제한만으로 직렬화했다고 보지 않는다.
- 입력 전체 검사(CRC·구조·헤더·**원본 레코드 수 = bronze 행 수 + 격리 행 수**·`source_event_id` 고유) 통과 전에는 아무것도 게시하지 않는다.
- 소유권 판정은 **다른 source_file_id의 활성 run manifest**에 같은 날짜가 있는지로 한다(파티션 manifest에도 `source_file_id`를 기록하지만 판정 근거는 활성 run). 하나라도 겹치면 잠금 안에서, 게시 시작 전에 실패하고 충돌 목록을 남긴다. 그래서 충돌한 run은 어떤 날짜도 게시하지 않는다.
- 같은 source_file_id 재처리는 새 run으로 전부 다시 게시하고, 모두 끝난 뒤에만 활성 포인터를 바꾼다. 활성 포인터 교체를 시도하기 전에 중단된 경우 이전 활성 run을 유지한다. 교체 시도 이후의 오류는 아래 "오류 후 결과 판정" 3분류를 따르며, 오류만으로 이전 run 유지나 롤백을 단정하지 않는다(v14).
- 여러 원본 파일이 같은 날짜를 나눠 갖는 정식 규칙(파일별 파티션 또는 병합 게시)은 **두 번째 달을 처리하기 전**(3단계 backfill 착수 전) 1단계 프로파일링의 월 경계 실측을 근거로 정한다.

**후보 보호 (v14)** — 게시한 새 후보가 활성화 전에 cleanup으로 지워지지 않게 한다. 새 영속 보호 레지스트리 대신 기존 파티션 잠금을 활성화 완료까지 유지한다(잠금 보유가 길어지고 실패 후보 회수가 늦어질 수 있음, PostgreSQL 세션 잠금은 완전한 fencing이 아님). 세부 근거: `docs/stage1/candidate-protection-contract-v2.md`.
- **정상 경로**: ① 입력 context 정상 종료와 최종 출력 검증 완료(아직 미게시) → ② `bronze_split` 획득, 다른 원본의 활성 run 기준 날짜 소유권 최종 검사 → ③ manifest에 들어갈 모든 출력 파티션 잠금을 중복 제거한 `(dataset, partition)` 사전순으로 **첫 게시 전에 전부** 획득(빈 출력은 파티션 잠금 없이 전역 잠금 아래 빈 manifest로 활성화) → ④ 모든 잠금을 유지한 채 게시하고 불변 run manifest 기록, 활성화 직전에 전역·전체 파티션 잠금의 실제 보유를 재확인(상실 관측 시 재획득해 이어가지 않음) → ⑤ 활성 포인터 원자 교체 후, 결과 판정을 거쳐 잠금을 역순 정리.
- **획득·해제 실패**: `LockBusyError`뿐 아니라 진입 중 SQL·연결 오류도 획득 실패다. 실패 객체의 전용 연결과 이미 잡은 잠금을 전부 정리하고, 해제 하나가 실패해도 나머지 정리를 계속한다. 원래 업무 예외를 주원인으로 보존하고, 함께 발생한 정리 오류도 별도로 기록한다. 획득 실패 시 아무것도 게시하지 않는다. 업무용 외부 연결은 닫지 않는다.
- **cleanup fail-closed**: 활성 포인터 열거 실패, 참조 manifest 누락·손상, `source_file_id`·`run_id` 등 참조 identity 불일치, 현재 포인터·pin 조회 오류가 있으면 "참조 없음"으로 보지 않는다. 보호 집합을 완성하기 전에는 tombstone 생성·버전 삭제를 하나도 하지 않고 그 cleanup을 실패시킨다. 정상적인 빈 활성 목록과 조회 오류를 구분한다. 활성 run 보호는 필수이며 현재 포인터 보호로 대체하지 않는다.
- **실패 후보**: 잠금이 풀린 뒤 현재 포인터가 가리키는 후보는 기존 규칙으로 남고, 포인터에 연결되지 않은 이동 완료 버전은 기존 cleanup 대상이 될 수 있다. 실패 run은 재개·재활성화하지 않는다. **미활성화 확정이고 중단 사유(공간 부족 등)가 해소된 경우에만** 새 `run_id`로 재실행한다.
- **자원 검사(두 가지를 분리)**
  - *이번 run 출력 상한*: 이 `run_id`의 모든 staging 산출물(중간 Parquet 포함)과 게시되어 version으로 이동한 산출물의 일반 파일 크기 합. 예약 메타데이터·raw·spill·다른 run 산출물은 제외. 귀속 기준은 run_id. 이동은 같은 파일시스템 rename만 허용(복사 게시 금지), 각 `(dataset, partition, run_id)`는 staging 또는 version 한 곳에서만 합산하며 양쪽 공존·예상 산출물 누락·탐색 오류·심볼릭 링크·특수 파일은 실패.
  - *가용 공간 하한*: staging·version이 위치한 `backend.data`(compose의 `/lake/data` 마운트) 파일시스템의 실제 free bytes. lake 루트가 아니라 data 파일시스템을 잰다(`/lake`와 `/lake/data`는 다른 파일시스템일 수 있음). spill도 이 파일시스템을 쓴다. raw 등 다른 경로의 점유량은 같은 파일시스템에 있을 때만 이 값에 반영된다. 다른 run의 실패 후보는 실제 점유를 통해서만 반영된다(출력 상한에 더하지 않음).
  - 측정 직렬화: 출력 작성 중에는 해당 run의 단일 writer 또는 쓰기가 멈춘 배치 완료 경계에서만 검사한다. 게시 중에는 대상 잠금을 보유한 오케스트레이터가 이동과 측정을 직렬화하며, 측정 중 같은 run의 동시 쓰기·이동을 금지한다(파티션 잠금만으로는 같은 run 내부의 병렬 쓰기·측정이 직렬화되지 않음).
  - 검사 시점: 실행 시작 전, 각 중간·최종 출력 배치 기록 후, 첫 게시 전, 각 파티션 게시 후, 활성화 직전. 초과·미만이면 중단(자동 재시도·강제 삭제·포인터 되돌리기 없음). 값은 호출자가 명시하고 운영값은 실측 후 정한다. 공간 예약이 아니므로 ENOSPC 가능성은 남는다.
- **오류 후 결과 판정**: *활성화 확인*(교체 성공을 직접 확인했거나 재조회한 활성 포인터가 이 run) / *미활성화 확정*(교체 시도 전 중단이 확인되고 run_id를 다른 실행이 쓸 수 없음) / *판정 불명*(교체 시도 후 성공 확인이 없고 재조회 실패 또는 다른 run을 가리킴). 성공 의미는 활성화 확인에만 준다. 활성화 확인 뒤의 정리·응답 오류는 기록만 하고 롤백하지 않는다. 불변 manifest 존재는 활성화 증거가 아니다. 판정 불명이면 자동 재게시·자동 새 run·이전 run 복귀를 금지하고 진단 근거와 run_id를 남겨 사람이 판단한다.

**필수 시험**: 파티션 하나를 게시한 뒤 중단해도 후속 독자는 직전 활성 run만 읽는다 / 그 상황에서 cleanup이 겹쳐도 활성 run과 pin된 파일이 남는다 / 서로 다른 파일의 두 run이 같은 날짜를 겨냥하면 하나만 성공하고 실패한 쪽은 어떤 날짜도 게시하지 않는다 / 같은 파일 재처리에서 날짜가 0건이 되면 이전 결과가 읽히지 않는다 / maintenance 정책이 run manifest·활성 포인터를 바꾸지 못한다 / 시각 형식 음성 시험(앞뒤 공백, 개행, 비ASCII 숫자, 없는 날짜·시각).

**분할 실행 관리 (v15)** — 저장 API(`lake_io` run manifest·활성 포인터)는 정책·형식·identity·집계·불변 기록과 **기존 manifest 재기록 거부**만 강제한다. 아래 실행 생애주기와 활성화 진입 조건은 분할 오케스트레이터(월 단위 진입점)가 강제한다. `real` 정책이라는 사실만으로 실제 분할 실행 자격이 입증되지 않는다.
- **run 예약(claim)**: 오케스트레이터는 그 run의 **첫 staging 쓰기 전에** 예약 메타데이터 `_manifests/_claims/<run_id>.json`을 배타 생성(같은 디렉터리 임시 파일 → fsync → hard link 설치, 이미 있으면 실패)하고 디렉터리를 fsync한다. 내용: `run_id`, `source_file_id`, `claim_token`(실행마다 새로 만든 128비트 이상 난수, 소문자 hex), 생성 시각(UTC), 코드 버전. 예약 쓰기는 run manifest와 같은 정책(real 분할 실행만, maintenance·fault_test 거부)을 따른다.
- **run ID 재사용 거부**: 예약이 이미 있거나 같은 `run_id`의 manifest가 있으면 그 run_id로 실행하지 않는다(예약 쓰기 예외 후 파일 존재 여부를 모르면 재조회하고, 존재하면 재사용으로 본다). 예약은 지우거나 덮어쓰지 않는다. run_id 생성 방식(무작위·시각 기반 등)은 자유지만 **생성 방식만으로 재사용 거부를 통과 처리하지 않는다** — 근거는 예약의 배타 생성이다.
- **실행 자격**: 활성화는 **예약을 만든 그 실행 객체**만 할 수 있다. 실행 객체는 예약 성공 시 만든 `claim_token`을 메모리에 보관하고(토큰은 실행 중 메모리와 예약 파일에만 두며 로그·보고서에 노출하지 않는다), 활성화 직전에 예약 파일을 다시 읽어 `run_id`·`source_file_id`·`claim_token`이 일치하는지 확인한다. 토큰은 같은 권한의 다른 프로세스에 대한 보안 인증 수단이 아니라 실행 혼동 방지 장치다.
- **되돌릴 수 없는 종료 상태**: 실행 객체의 상태는 `claimed → running → (activation_attempted) → finished`로만 진행한다. 예약 이후 어떤 단계에서든 실패·예외·중단·잠금 상실을 관측하면 즉시 `aborted`로 바꾸고 **활성화 권한을 영구 폐기**한다. `aborted`·`finished`에서 다른 상태로 돌아가지 않으며, 같은 프로세스에서 예외를 잡은 뒤에도 그 run으로 게시·활성화를 다시 시도할 수 없다. 예약 파일에서 토큰을 다시 읽어 새 실행 객체에 자격을 복원하는 것을 금지한다(재개 없음, 새 run_id로 재실행). 프로세스가 끝나면 실행 객체도 사라지므로 이전 run은 활성화할 수 없다.
- **활성화 진입 조건**(모두 참일 때만 활성 포인터 교체를 시도): ① 실행 자격 확인 ② 입력 전체 검증(CRC·CSV·행 수·ID 고유) 통과 ③ 분할 게이트(원본 레코드 = bronze + 격리) 통과 ④ manifest의 모든 파티션 게시 완료와 불변 manifest 기록·재조회 일치 ⑤ 후보 보호의 활성화 직전 잠금 보유 재확인 ⑥ 자원 검사의 활성화 직전 시점 통과 ⑦ 활성 포인터의 현재 값이 **기준값**과 같음. 기준값은 예약 직후·첫 입력 읽기 전에 그 `source_file_id`의 활성 포인터를 한 번 읽어 고정한다(낙관적 기준값, 없으면 "없음"). 준비·게시 중 다른 run이 활성화되어 값이 바뀌었으면 이번 실행을 거부하며(`aborted`), 기준값을 갱신해 같은 run을 계속하지 않는다. ⑦은 ⑤의 잠금 보유 확인을 대체하지 않으며 CAS·완전한 fencing이 아니다. 하나라도 거짓이면 교체를 시도하지 않으며 결과는 "미활성화 확정"이다.
- **기록 예외의 해석**: 예약·manifest·포인터 쓰기에서 설치 후 fsync 등이 실패하면 이미 기록됐을 수 있다. 쓰기 예외만으로 미기록을 단정하지 않고 재조회 결과로 판정한다(포인터는 "오류 후 결과 판정" 3분류).
- **측정 API 정식 의존성**: 자원 검사의 run 출력 상한·가용 공간 하한은 `lake_io.run_budget`의 `measure_run_outputs`·`check_run_budget`(Veri 승인, PR #5)을 사용한다. 같은 목적의 다른 측정 모듈을 따로 두지 않는다. 기능을 늘릴 때는 이 모듈의 변경으로 검토한다.

**분할 실행 관리 필수 시험 (v15)**
11. 같은 run_id 예약 두 번(순차·동시, 배리어) → 정확히 하나만 성공, 나머지는 staging 쓰기 0건
12. 예약 없이 staging 쓰기·manifest 기록·활성화 시도 → 오케스트레이터가 거부
13. 예약 설치 후 fsync 오류 주입 → 재조회로 존재 확인, 그 run_id 재사용 거부
14. **첫 포인터 교체 시도 전** 프로세스 강제 종료 후 같은 run을 새 프로세스에서 활성화 시도(토큰 없음·다른 토큰·예약 파일에서 토큰 복원) → 거부, 이전 활성 run 유지. **교체 시도 이후** 강제 종료는 재조회와 "오류 후 결과 판정" 3분류를 따르며, 재개·재활성화·자동 롤백 없음을 확인
14a. 같은 프로세스에서 게시 중 예외를 잡은 뒤 그 run으로 게시·활성화를 다시 시도 → `aborted` 상태로 거부, 교체 시도 0건
15. 진입 조건 ①~⑦ 각각 하나만 거짓으로 만들기 → 교체 시도 0건, "미활성화 확정"
16. 기준값 고정 뒤 준비·게시 중 다른 run 활성화(⑦) → 이번 실행 `aborted`, 기준값 갱신 후 계속 진행 없음, 두 run의 버전 모두 보호 규칙 준수. 예약 직후 기준값을 읽기 전에 활성화된 run은 정상 기준값으로 취급
17. maintenance·fault_test 정책으로 예약 쓰기 → 거부
18. 정식 측정 API가 `run_budget`임을 확인(오케스트레이터가 다른 측정 모듈을 import하지 않음)

**후보 보호 필수 시험 (v14)** — 실제 PostgreSQL 잠금·파일 저장소·cleanup을 쓰고, 경합 시점은 이벤트·배리어·준비 신호로 맞춘다(sleep 추정 금지).
1. 다중 잠금 일부 획득 후 busy·SQL·연결 오류 → 미게시, 전용 연결·기획득 잠금 전부 정리
2. 해제 하나 실패 → 나머지 정리 완료, 원래 예외 보존
3. 버전 이동 직후·파티션 게시 사이 cleanup 경합 → 활성화 전 후보 삭제 없음, 활성화 후 정확한 버전 읽기
4. 전역 잠금만 상실·앞선 파티션 잠금 상실 → 관측 후 활성화 거부, 재획득 재개 없음
5. 게시 중 강제 종료 → 이전 활성 run 읽기 유지, 새 run 성공 뒤 후보 회수는 활성 run·pin 보호 준수
6. 활성화 성공 후 응답·해제 오류 → 활성화 확인 유지, 롤백 없음
7. 교체 결과 미확인 + 재조회 실패/다른 run 활성 → 판정 불명, 자동 재게시 차단, manifest만 존재해도 성공 판정 금지
8. 재처리 날짜 소멸·빈 출력·소유권 충돌·maintenance 거부, 실패 후보 잔존 중 공간 부족
9. 활성 포인터 열거 오류·참조 manifest 누락/손상·identity 불일치·pin 조회 오류 각각 주입 → tombstone·삭제 0건, 조회 순서(현재 포인터·활성 참조 → pin) 검증
10. staging→version 이동 전후 출력 합계 동일, 중간 산출물 포함, 다른 run 실패 후보는 출력 상한에서 제외되고 data 파일시스템 가용 공간에는 반영, 공존·누락·탐색 오류 거부, 경계값과 각 검사 시점, lake 루트와 data가 다른 파일시스템일 때 data 쪽을 측정 대상으로 고르는지

차단 기준: 후보 조기 삭제, 활성 버전 손실, 잠금 누수, 중단 후 자동 활성화, run_id 재사용, 실행 자격 없는 활성화, 불명 결과를 실패로 확정하거나 자동 재게시하는 경우가 재현되면 게시 연결 승인을 멈춘다. 잠금 유지 비용·처리 성능은 별도 실측이다.

### 6.2 상품 차원과 SCD2 (H2 반영)
REES46에는 상품 마스터 변경 이력이 없으므로 real 분석과 SCD2 학습을 분리한다.

| 테이블 | 성격 | 용도 |
|---|---|---|
| `dim_product` | product_id 그레인의 **현재 상태(Type 1)**: 최근 관측 비결측 brand·category_id, first_seen, last_seen, 관측 다양성 지표(서로 다른 brand·category 수) | real 분석용 |
| `dim_product_attr_combo` | (product_id, brand, category_id) **관측 속성 조합** 그레인. 대리 키 `attr_combo_sk` | real 분석용. 팩트는 이벤트에서 관측한 조합을 이 키로 **직접** 연결하므로 시점 조인이 필요 없다 |
| `ops.product_attr_runs` | 이벤트 시각 순서로 본 **연속 관측 구간**(A→B→A는 구간 3개) | 프로파일링 보고용. 업무상 유효 기간으로 해석하지 않으며 조인에 쓰지 않는다 |
| `lab.dim_product_scd2` | **연습용 합성 상품 마스터 fixture**로 만든 SCD Type 2 | DW 개념(SCD2, 시점 조인) 학습용. real 마트에 연결하지 않음 |

- 1단계 프로파일링: product_id별 brand·category_id 변동 수, 같은 시각 상충 값, 결측 ↔ 값 전환을 측정하고 결과를 보고한다.
- **SCD2 fixture 실습 범위**
  1. 소수 상품의 날짜별 **전체 스냅샷** 파일(가격·브랜드·카테고리 변경, 삭제·재등장 포함). 각 파일에 스냅샷 시각 `snapshot_ts`, 각 행에 원천 변경 시각 `updated_at`.
     - **삭제 표현**(V3-M5): 이전 스냅샷에 있던 상품이 다음 스냅샷에 없으면 그 `snapshot_ts`를 시각으로 하는 **tombstone 행**(`is_deleted = true`)을 만든다. 재등장하면 새 버전을 연다.
     - 연속 스냅샷에서 값이 바뀌지 않은 행은 버전을 만들지 않는다(중복 제거).
     - **현재 행 규칙**: 삭제되지 않은 상품은 `valid_to IS NULL`이고 `is_deleted = false`인 행이 정확히 1개. 삭제된 상품은 그런 행이 0개이고 마지막 버전이 tombstone.
     - **시점 조인 규칙**: 이벤트 시각이 tombstone 구간에 들어가면 `product_state = deleted`로 매칭한다. fixture 테스트는 이 경우를 의도적으로 1건 이상 포함한다.
  2. **방법 A — dbt snapshot(timestamp 전략)**: 스냅샷 파일을 날짜 순서대로 하나씩 반영하며 실행한다. 이 방법은 **순서대로 들어오는 변경만** 다룬다. [3]
  3. **방법 B — 전체 이력 재구축**: 모든 스냅샷에서 변경 행과 tombstone 행을 만든 뒤 시각 순으로 정렬하고 창 함수(`LEAD`)로 `[valid_from, valid_to)`를 다시 만드는 SQL 모델.
  4. **늦게 도착한 과거 변경**은 방법 A로 보정하지 않는다(범위 밖으로 명시). 방법 B로 재구축하고, 방법 A 결과와의 차이를 학습 기록으로 남긴다.
  5. 같은 product_id·같은 `updated_at` 충돌은 fixture 생성 규칙에서 금지하고 테스트로 검출한다.
- 시점 조인 연습: 연습용 합성 이벤트 fixture와 `lab.dim_product_scd2`를 이벤트 시각으로 조인하고, 각 이벤트가 정확히 1개 버전(삭제 상태 tombstone 버전 포함)에 매칭되는지 테스트한다.

### 6.3 레이어
| 레이어 | 위치 (로컬 / 클라우드) | 형식 | 원칙 |
|---|---|---|---|
| raw | 로컬 `lake/raw/` / GCS `raw/` | 원본 압축 CSV(`.csv.gz`, `.zip`, 6.1) | 수정 금지. 수집기만 새 파일 추가 가능(8.5) |
| bronze | `bronze_real/event_date=…`, `bronze_stream` | Parquet | 값은 그대로, ID 부여. 파티션은 버전 디렉터리로 게시(8.5) |
| silver | `silver_events/event_date=…` | Parquet | 정제·표준화, `data_origin`, `quality_flags`, 세션 키. 버전 디렉터리로 게시(8.5) |
| fault_test | `fault_test__<fault_batch_id>__{bronze,silver,quarantine,tmp,eval}` | Parquet·JSON | 평가 전용, DW 적재 금지(9.1) |
| quarantine | `quarantine_bronze_split`, `quarantine_silver` | Parquet | 규칙 위반 행과 사유. 분할 단계 격리와 정제 단계 격리를 분리 |
| DW staging | PostgreSQL / BigQuery `stg_run_{run_id}` | 테이블 | run별 임시 |
| DW core·marts | `core`, `marts` (게시본) | 스타 스키마·마트 | 검증 통과본만 |
| ops | `ops` | 메타데이터 | 실행·품질·비용·manifest |

**데이터셋 이름 규칙 (v9)**: 위 표의 lake 경로 첫 부분은 `lake_io`의 **평평한 데이터셋 이름**이다(`/` 없음). 실제 위치는 `lake/data/<dataset>/<partition>/v=<run_id>/`, 포인터는 `lake/data/_manifests/<dataset>/<partition>.json`이다. 이름이 경로 한 칸이므로 `bronze_real`과 `bronze_real_x` 같은 문자열 접두 관계는 저장 경로 충돌을 만들지 않는다.
- **real 계열**: 코드의 고정 허용 목록(`bronze_real`, `bronze_stream`, `silver_events`, `quarantine_bronze_split`, `quarantine_silver`)에 있는 이름만 쓴다.
- **fault 계열**: 검증된 `fault_batch_id`와 고정 layer 집합(`bronze`, `silver`, `quarantine`, `tmp`, `eval`)으로 생성 함수가 만든 `fault_test__<fault_batch_id>__<layer>`만 쓴다.
- **쓰기 허용 판정**: 단순 접두 검사가 아니라 "현재 실행 모드·batch에 대해 생성된 허용 이름 중 하나인지"로 판정한다. 레지스트리 우회, 다른 batch의 fault 데이터셋, 미허용 layer, fault 모드의 real 출력 이름은 모두 거부한다(음성 시험).

### 6.4 스타 스키마 (real)
```
                dim_date ─┐
                dim_time ─┤
 dim_category ─ dim_product / dim_product_attr_combo ─┤
                dim_user ─┤
                          ├── fct_events      (그레인: source_event_id 1건)
                          ├── fct_sessions    (그레인: 세션 키 1개)
                          ├── fct_orders      (그레인: 구매가 있는 세션 1개)
                          └── fct_order_items (그레인: 주문 × 상품)
```

| 테이블 | 그레인 | 주요 컬럼 |
|---|---|---|
| `dim_date`, `dim_time` | 날짜, 분 | 표준 날짜·시간 속성 |
| `dim_category` | category_id | category_code, 분해된 대·중·소 분류, 결측 여부 |
| `dim_user` | user_id | 첫 관측일, 첫 구매일(누적 규칙 4.4), 첫 구매 코호트 월 |
| `fct_events` | source_event_id | event_ts_utc, event_date, date_key, time_key, user_id, session_key, product_id, attr_combo_sk, category_id, event_type, price_at_event, quality_flags, data_origin(항상 real) |
| `fct_sessions` | session_key | session_start_date(파티션), 시작·종료, 이벤트 수, view/cart/purchase 이벤트 수, 단계 도달 여부, session_status(4.4), long_session, data_origin |
| `fct_orders` | session_key (구매 있음) | session_start_date(파티션), 주문 시각 = 세션 내 첫 purchase 시각, `purchase_event_count`, `purchase_price_sum`, 사용자 첫 주문 여부(정렬: 주문 시각 → session_key 사전순), data_origin |
| `fct_order_items` | session_key × product_id | session_start_date(파티션), `purchase_event_count`, `purchase_price_sum`, `distinct_price_count`, `min_price`, `max_price` (수량으로 해석하지 않음), data_origin |

`data_origin`은 2.1 원칙에 따라 real 팩트·마트에도 컬럼으로 두고 값은 항상 `real`이며, 테스트로 검사한다.

금액은 소수점 오차를 피하기 위해 고정소수점(예: NUMERIC/DECIMAL)으로 저장하고, 통화 단위는 데이터 설명에 없으므로 ‘단위 미상’으로 표기한다.

### 6.5 분석 마트 (real 전용)
| 마트 | 그레인·내용 |
|---|---|
| `mart_daily_kpi` | 날짜: 활성 사용자, 세션, 단계별 도달 세션, 주문, 근사 구매액 |
| `mart_funnel_reach` | 날짜(session_start_date) × 카테고리: 세션×카테고리 그레인의 단계 **도달** 수(비순서). 일별 집계 마트로 게시(9.3) |
| `mart_funnel_ordered` | 날짜(session_start_date) × 카테고리: 같은 상품 기준 view→cart→purchase **순서 통과** 수. 일별 집계 마트로 게시(9.3) |
| `mart_cart_abandonment` | cart가 있는 (세션, 상품): 첫 cart 시각, 완전 관측 여부(C), C 안이면 10.2 배타적 결과 분류, C 밖이면 관측된 결과만 기록, `late_same_session_purchase`. **적재 범위 backfill 후 전체 재빌드**(9.3) |
| `mart_category_performance` | 카테고리·브랜드·가격대: 조회 세션, 구매 세션, 구매율, 최소 표본 충족 여부. 기간 전체 마트(9.3) |
| `mart_cohort_retention` | 첫 구매 월 × 경과 월: 달력 월 리텐션, 고정 추적 누적 재구매(10.2). 기간 전체 마트(9.3) |
| `mart_rfm` | 사용자: 기준일, R/F/M, 점수, 세그먼트, 규칙 버전. 기간 전체 마트(9.3) |
| `mart_time_pattern` | 요일 × 시간대(UTC): 세션, 구매율. 기간 전체 마트(9.3) |

### 6.6 dbt 테스트
- 그레인 키 고유성·not null, 허용값(event_type, data_origin), 팩트 → 차원 관계.
- 팩트·마트에 real 외 행(`fault_test`, `replay`) 0건.
- `mart_funnel_ordered`: 뒤 단계 수 > 앞 단계 수이면 **오류**. `mart_funnel_reach`: 역전 가능하므로 경고 대신 비율을 리포트(L 반영).
- `lab.dim_product_scd2`: product_id별 구간 비중첩, 삭제되지 않은 상품은 현재 버전 정확히 1개·삭제된 상품은 0개(6.2), **연습용 팩트 각 행이 정확히 1개 버전에 매칭**, 방법 A·B 결과 비교 리포트.
- `fct_events.attr_combo_sk`: 모든 행이 `dim_product_attr_combo`에 존재.
- 세션 귀속: 세션 키가 두 귀속일에 동시에 존재하지 않음, `session_index`와 `fct_sessions`의 귀속일 일치.

---

## 7. 기능 명세와 수용 조건

| ID | 기능 | 처리 규칙 | 수용 조건 |
|---|---|---|---|
| F-01 | 수집 | 임시 파일 → 완료 후 이동, 크기·자체 해시 기록 | 재실행 시 중복 저장 없음, 부분 파일 미적재 |
| F-02 | 원본 보존 | raw 읽기 전용 | 수집 후 raw 해시 변경 0건(변경 감지 목적) |
| F-03 | 날짜 분할 적재 | 스키마 명시, source_event_id 부여 | 원본 행 수 = bronze 행 수 + 격리 행 수, source_event_id 고유, 같은 파일 재처리 시 ID 동일 |
| F-04 | 결함 주입 사본 | 9.1 규칙 | 같은 코드 버전·설정·seed·입력에서 **정규화된 행 다중집합**(각 행의 정규화 직렬화 해시와 그 출현 횟수)이 동일. 파일 바이트 체크섬은 기준으로 쓰지 않음 |
| F-05 | 데이터 구분 | `data_origin`(real / fault_test / replay), 경로 분리(6.3), 실행 모드(9.1) | DW 팩트·마트에 real 외 행 0건, 적재기가 non-real 입력을 거부, `fault_eval` 전후 real silver·session_index·DW 불변 |
| F-06 | 결함 주입 | 9.1, 한 행에 결함 1종 원칙 | manifest에 (source_event_id, 결함 유형, 변형 내용, 기대 처리 결과) 기록 |
| F-07 | 정제 | 7.1 규칙, real과 fault_test에 같은 코드 | 사유별 건수 기록, 결함 유형별 정밀도·재현율과 정상 행 오격리율 산출 |
| F-08 | 스트리밍 sink | foreachBatch + 단일 최종 DB 트랜잭션(9.4) | 9.4 장애 모델의 각 주입 지점에서 **독립 참조 계산**과 레코드별 분류·수용 ID 집합·창 집계가 일치(중복·누락 0) |
| F-09 | 수신 레코드 분류 | 고정 순서 malformed → future → duplicate → late → accepted (9.4) | 캡처한 오프셋 구간 `[start, end)`의 모든 레코드가 `(topic, partition, offset)` 기준으로 정확히 한 분류에 속하고, 분류가 참조 계산과 일치. manifest ack 대조 결과 별도 보고 |
| F-10 | 실시간 지표 | 1분 창, 수용 이벤트 기준, 키 (창 시작, 지표명, 차원값) | 참조 계산의 창 집계·확정 창 집합·배치별/최종 경계와 일치, 확정 창 값 불변, 경계 단조 증가 |
| F-11 | DW 적재 | run별 스테이징 | 같은 날짜 재실행 시 게시본 중복 없음 |
| F-12 | 차원·팩트 | dbt, 6.6 테스트 | 6.6 테스트 전부 통과 |
| F-13 | Airflow DAG | 4.2, max_active_runs=1 | 실패 날짜부터 필요한 영향 범위(이후 날짜 포함)를 재실행 가능, 게이트 실패 시 게시 안 됨, 직전 게시본 유지 확인 |
| F-14 | 분석 재현성 | 저장된 SQL/노트북 | 재실행 결과 일치 |
| F-15 | 성능 측정 | 9.2 조건 기록 | 조건 기록 포함, 각 조건 최소 3회 측정(제안), 결과는 학습 기록이며 일반적 성능 우위 주장에 쓰지 않음 |
| F-16 | 클라우드 배포 | bootstrap / 실험 스택 분리 | 실험 스택 `apply` → 1일치 성공 → `destroy` 후 **실험 스택 자원 목록**의 잔여 0, bootstrap 잔존 목록과 일치 |
| F-17 | 비밀값 관리 | 저장소에 비밀값 없음 | 비밀값 검사 도구 통과 |
| F-18 | 버전 고정 | 0단계 호환표·lock | 각 기술 착수 단계의 smoke test(9.5) 통과 |
| F-19 | 로컬 저장소 계약 | 8.5 권한·버전 게시·잠금 | 8.5의 0단계 시험 전부 통과 |
| F-20 | 재생 세대 분리 | 9.4 세대 전용 토픽 | 9.4 세대 분리 필수 시험 통과 |

### 7.1 정제 규칙
| 대상 | 규칙 | 처리 |
|---|---|---|
| ID 중복 | 같은 source_event_id(결함 사본에 주입한 재전송) | 1건 유지(주입 재전송 제거) |
| 내용 동일·ID 상이 | 모든 원본 컬럼이 같은 다른 행 | **삭제하지 않음**, `content_duplicate_suspect` 플래그 |
| 필수값 결측 | event_time, event_type, product_id, user_id, user_session 중 하나라도 결측 | 격리 (M4 반영) |
| event_time | 파싱 실패, 관측 기간 밖 시각 | 격리 |
| event_type | 허용값 외 | 격리 |
| price | 0 이하·극단값 | 1단계 EDA로 기준 확정 전에는 플래그만(탐지로 집계, 제거로 집계하지 않음) |
| category_code, brand 결측 | 데이터 특성 | ‘unknown’ |
| 순서 | 세션 내 event_time 정렬 | 정렬 후 세션 지표 계산 |
| 같은 세션 다중 purchase | 제공자 설명 | 주문 1건(1단계 확인 결과에 따라 재검토) |

---

## 8. 기술 구성

### 8.1 로컬 (Docker Compose)
| 영역 | 선택 (제안) | 역할 |
|---|---|---|
| 언어 | Python + SQL | 수집, 재생기, 분석 |
| 데이터 저장소 | 로컬 파일시스템 디렉터리 `lake/` (Docker bind mount) | raw·bronze·silver·quarantine·fault_test. 권한·쓰기·게시 규칙은 8.5, 접근은 저장소 인터페이스로만 |
| 대용량 처리 | Apache Spark (PySpark 배치 + Structured Streaming) | 분할·결함 주입 사본·정제·스트리밍 |
| 메시지 큐 | Apache Kafka (단일 브로커) | 실시간 이벤트 |
| DW | PostgreSQL | 로컬 스타 스키마 |
| 변환·테스트 | dbt (postgres / bigquery 어댑터) | DW 모델링 |
| 오케스트레이션 | Apache Airflow | 날짜 단위 배치 |
| 분석 | Jupyter, pandas(집계 결과만), SQL | EDA·분석 |
| 대시보드 | Metabase | 시각화 |

### 8.2 버전 호환표 (M2 반영, 0단계 필수 산출물)
아래 항목의 버전을 정하고 lock 파일과 이미지 태그로 고정한다. **현재 버전 미정이므로 특정 조합의 호환을 주장하지 않는다.**
- Python, Java, Spark, Spark의 Scala 바이너리 버전
- Spark–Kafka 커넥터, GCS·BigQuery 커넥터(로컬은 파일시스템 경로라 S3 커넥터 불필요)
- 저장소 인터페이스용 Python 라이브러리(로컬 파일 API, GCS SDK 또는 URI 지원 라이브러리 중 착수 시 선택)
- Kafka, PostgreSQL JDBC 드라이버
- Airflow와 Google provider
- dbt-core, dbt-postgres, dbt-bigquery
- Terraform, Google provider
컨테이너별 의존성을 분리한다(Spark 이미지와 Airflow 이미지에 같은 라이브러리를 섞지 않음).

### 8.3 클라우드 (Google Cloud)
| 로컬 구성 | 클라우드 대응 (제안) |
|---|---|
| 로컬 lake 디렉터리 (`LocalBackend`) | Cloud Storage 버킷 (`GcsBackend`, raw·lake·checkpoint). 저장소 인터페이스의 구현만 바꾸며, 게시 의미(8.5)는 백엔드별로 따로 구현·시험한다 |
| 로컬 Spark 배치 | 서버리스 Spark **배치** 워크로드 (Airflow `DataprocCreateBatchOperator`로 제출) [5][6] |
| 로컬 Structured Streaming | **VM의 Spark Streaming 컨테이너**(Spark local 모드). sink는 로컬과 같은 로직을 쓰는 **VM의 PostgreSQL serving 컨테이너**. serving의 데이터 디렉터리(이벤트·장부·진행 상태)는 **VM 영구 디스크 볼륨**에 둔다. 체크포인트는 GCS 버킷(GCS 커넥터는 8.2 호환표에 포함). 체크포인트와 serving DB는 **같은 실행 세대(run_generation)** 로 묶어, 한쪽만 초기화되면 스트림 시작을 거부한다 |
| serving → BigQuery | Airflow가 **확정(finalized)된 창만** `(window_start, metric, dim)` 키로 내보낸다. 내보내기 단위는 확정 시각 구간이며 `export_batch_id`로 기록한다. BigQuery 적재는 해당 구간을 교체하는 방식으로 멱등하게 하고, 실패 시 같은 구간을 재실행한다. 결과는 replay 운영 데이터셋 `ops_stream`에 두고 real 분석 마트와 분리한다 |
| PostgreSQL | BigQuery (stg_run, core, marts, ops) |
| Airflow, Kafka, 재생기, Metabase | Compute Engine VM 1대에서 Docker Compose |
| 이미지 | Artifact Registry |
| 비밀값 | **Secret Manager + 최소 권한 서비스 계정** (VM 메타데이터에 비밀값 저장 안 함) |
| 비용 통제 | 예산 알림 + BigQuery 쿼리당 처리량 한도 + 서버리스 Spark 배치 실행 시간·자원 상한 + Airflow 재시도·동시성 상한 + 종료 절차(11.3) |

- 서버리스 Spark를 상시 스트리밍 대체로 가정하지 않는다.
- VM 메모리는 Airflow·Kafka·Spark Streaming 동시 실행 실측(7단계)으로 정한다.
- 관리형 Airflow(Cloud Composer)는 비용 때문에 기본안에서 제외한다.

### 8.4 Terraform 구성 (M8 반영)
```
infra/
  bootstrap/           # 1회 생성, destroy 대상 아님
    state_bucket       #   원격 상태 버킷(버전 관리·삭제 보호)
    apis               #   필요한 API 활성화
    deployer_sa        #   배포용 서비스 계정
  envs/dev/            # 실험 스택 (bootstrap 버킷을 backend로 사용)
  modules/
    storage/           # raw, lake, checkpoint 버킷 (실험용은 force_destroy 허용, 수명 주기 규칙)
    bigquery/          # 데이터셋, 개발용 테이블 만료
    iam/               # 런타임 서비스 계정, 최소 권한
    compute/           # VM, 방화벽, 영구 디스크(Kafka 로그·Airflow 메타DB·PostgreSQL serving), 시작 스크립트
    registry/          # Artifact Registry
    secrets/           # Secret Manager 비밀
    budget/            # 예산 알림
```
- **삭제 대상 목록**(실험 스택 전 자원)과 **잔존 허용 목록**(bootstrap 버킷·API·배포 계정, 결제 계정 연결)을 문서로 관리한다.
- 이미지 build/push는 Terraform 밖의 스크립트(또는 CI)로 수행한다.
- **bootstrap 최초 실행 절차**: ① 콘솔에서 프로젝트 생성·결제 계정 연결(수동, 기록) → ② 사용자 인증(gcloud 애플리케이션 기본 인증)으로 `bootstrap`을 **로컬 상태**로 apply(상태 버킷·API·배포 계정 생성) → ③ bootstrap 상태를 새 상태 버킷으로 이전(`terraform init -migrate-state`) → ④ 이후 `envs/dev`는 배포 계정 권한(가장 작은 역할 묶음)으로 실행. 세부 명령은 착수 시 고정 버전 문서로 확인한다.


### 8.5 로컬 저장소 계약 (V7-M1·M2·M4 반영)
여러 컨테이너가 같은 디렉터리를 보는 것만으로는 안전한 쓰기·게시가 보장되지 않으므로 다음 규칙을 둔다.

**권한**
- 모든 컨테이너를 호스트 사용자와 같은 UID/GID로 실행하고 umask는 `022`로 둔다. 전체 쓰기 허용(777) 권한으로 문제를 우회하지 않는다.
- 마운트는 두 디렉터리로 나눈다: `lake/raw`와 `lake/data`(bronze·silver·quarantine·fault_test·_manifests).
  - 수집기 컨테이너만 `lake/raw`를 쓰기 가능으로 마운트한다. 다른 컨테이너는 `lake/raw`를 읽기 전용으로 마운트하고, `lake/data`의 쓰기 가능 마운트로 raw에 우회 접근할 수 없게 한다.
  - 수집기는 `raw/_incoming/`에 임시 다운로드 → 크기·압축·해시 확인 → **새 파일명**으로 이동해 게시한다. 같은 이름의 raw 파일이 이미 있으면 덮어쓰지 않고 실패한다.
- 호스트 사용자는 여전히 raw를 수정할 수 있다. 이 한계는 해시 재확인(F-02)으로 감지한다.

**쓰기와 게시**
- 데이터셋 파티션은 제자리 덮어쓰기를 하지 않는다. 작성자는 `_staging/<run_id>/`에 전체를 쓴 뒤 검증하고, 검증된 결과를 버전 디렉터리 `…/event_date=D/v=<run_id>/`로 옮긴다.
- 게시는 **포인터 파일** `_manifests/<dataset>/<partition>.json`(현재 버전과 파일 목록·행 수·해시)을 같은 파일시스템 안에서 임시 파일 작성 후 `rename`으로 교체해 수행한다. 단일 파일 rename만 원자적이라고 보고, 디렉터리 전체 덮어쓰기는 원자적이라고 가정하지 않는다.
- 독자(Spark, DuckDB, 적재기)는 포인터가 가리키는 파일 목록만 읽는다. 디렉터리 전체를 와일드카드로 읽지 않는다.
- 같은 데이터셋 파티션의 작성자는 하나로 제한한다. 잠금은 PostgreSQL advisory lock(키 = 데이터셋·파티션)으로 잡는다. `weekly_maintenance`도 같은 잠금을 쓴다.
- 정리 작업은 현재 포인터가 가리키는 버전과 보존 기간(제안 7일) 안의 직전 버전을 지우지 않는다. 실행 중인 run이 기록한 읽기 버전도 지우지 않는다.

**저장소 인터페이스와 클라우드 이전**
- 코드는 파일을 직접 다루지 않고 `lake_io` 인터페이스(목록, 읽기, staging 쓰기, 게시, 버전 삭제)만 쓴다. 구현은 `LocalBackend`와 `GcsBackend` 두 가지다.
- 논리 계약(버전 디렉터리 작성 → 포인터 게시)은 같고, 실제 게시 연산은 백엔드별로 구현한다. GCS에서 포인터는 단일 객체 쓰기로 교체하며, 객체 이동·이름 변경의 원자성에는 기대지 않는다. 세부 동작은 착수 시 공식 문서로 확인한다. [8]
- Spark는 로컬 경로 또는 GCS 커넥터로 staging에 쓰고, 게시는 `lake_io`가 수행한다.
- 다운로드 임시 파일과 최초 CSV 순차 파싱(6.1)은 클라우드에서도 VM의 로컬 작업 디렉터리를 쓴 뒤 결과를 업로드한다.

**0단계 시험**: 컨테이너별 권한 확인, 비수집기 컨테이너의 raw 쓰기 거부, 수집기의 raw 덮어쓰기 거부, 작성 도중 강제 종료 시 포인터 불변, 게시 중 동시 읽기가 이전 또는 새 버전 중 하나만 보는지, 두 번째 작성자 거부, 정리 작업이 읽는 중인 버전을 지우지 않는지.

---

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

## 10. 데이터 분석 흐름 (상세)

모든 분석은 real 데이터로만 한다. 아래 질문·정의는 계획이며, 결과는 분석 후 채운다. 기준값(최소 표본, 가격대 경계, 사분면 경계 등)은 **10.3 품질 확인 단계에서 확정**하고 지표 정의서 버전에 기록한다.

### 10.1 1단계 — 질문 정의
| 고민 | 분석 질문 | 마트 |
|---|---|---|
| 구매가 적다 | Q1. 조회 → 장바구니 → 구매 중 어느 단계에서 가장 많이 이탈하는가? 카테고리별로 다른가? | funnel_reach, funnel_ordered |
| 장바구니에 담고 안 산다 | Q2. 담은 상품을 사지 않은 경우와 산 경우는 무엇이 다른가? | cart_abandonment |
| 어떤 상품군에 집중할까 | Q3. 조회는 많지만 구매율이 낮은 카테고리·브랜드·가격대는? | category_performance |
| 다시 사는 고객이 적다 | Q4. 첫 구매 코호트별 재구매는 어떻게 변하는가? | cohort_retention |
| 고객을 나눠 관리 | Q5. R·F·M으로 나눈 고객군의 구성과 특징은? | rfm |
| 언제 마케팅할까 | Q6. 요일·시간대(UTC)별 구매율 차이가 있는가? | time_pattern |

질문마다 “답을 알면 바꿀 수 있는 행동”을 한 줄로 적는다.

### 10.2 2단계 — 지표 정의서 (H7·M5·H-F 반영)
공통: 세션·주문 기반 비율 지표는 기본적으로 `final` 세션만 사용한다(4.4). 시각은 UTC.

**세션·퍼널**
| 지표 | 정의 (초안) | 주의 |
|---|---|---|
| 유효 세션 | 격리되지 않은 이벤트가 1건 이상인 `final` 세션 | — |
| 세션 구매율 | 구매 세션 ÷ 유효 세션 | 0~1 |
| 조회 세션 구매율 | (view와 purchase가 모두 있는 세션) ÷ view가 있는 세션 | 조회 없는 구매 세션 비율은 별도 보고 |
| 단계 도달 퍼널 | 세션 × 카테고리 그레인에서 해당 카테고리 상품의 view·cart·purchase 존재 여부 | 비순서, 단계 역전 가능 |
| 첫 이벤트 기준 순서형 퍼널 | 세션 × 상품 그레인. view 도달 = view 있음. cart 도달 = **첫 view 이후의 첫 cart**가 있음. purchase 도달 = 그 cart 이후 purchase가 있음 | 뒤 단계 > 앞 단계면 오류. cart→view→cart→purchase는 두 번째 cart로 인정됨 |
| 카테고리 조회 세션 구매율 | 카테고리 c의 상품을 조회한 세션 중, **같은 세션에서 카테고리 c의 상품을 구매**한 세션의 비율 | 세션 × 카테고리 그레인, 카테고리 합계 ≠ 전체(비가산) 표시 |
| 가격대 귀속 | (세션, 상품) 그레인에서 그 상품의 **첫 view 이벤트 `price_at_event`** 로 가격대 결정 | 가격대 경계는 10.3에서 확정 |
| 시간대 귀속 | 세션 시작 시각의 요일·시(UTC) | — |

**장바구니 결과** (그레인: cart가 있는 (세션, 상품). 기준 시각 = 그 세션에서 해당 상품의 **첫 cart** 시각)

**완전 관측 집합 C** (V3-H5 반영): 기준 시각 + 7일 **<** `observation_end`인 cart만 C에 넣는다. 아래 분류와 7일 구매율, 집단 비교는 **C 안에서만** 계산한다. C 밖 cart는 결과가 관측됐더라도(빠른 구매 포함) 비교에 넣지 않고, 건수와 관측된 결과를 기술 통계로만 따로 보고한다.

모든 분류는 **같은 추적 창 `(기준 시각, 기준 시각 + 7일]`** 안의 purchase만 본다(V4-M3). 추적 창은 우측 포함이고 관측 구간 `[시작, observation_end)`은 우측 배타이므로, 창 전체가 관측되려면 `기준 + 7일 < observation_end`여야 한다(시각 정밀도는 원본의 초 단위). 재구매율의 E도 같은 원칙을 쓴다.

| 결과 분류 | 정의 (위에서부터 우선 적용, 배타적) |
|---|---|
| 같은 세션 구매 | 추적 창 안에서 같은 세션의 같은 상품 purchase |
| 후속 구매 | 위가 아니고, 추적 창 안에서 같은 사용자가 다른 세션에서 같은 상품 purchase |
| 미구매 | 위가 아님(C 안이므로 추적 창 전체가 관측됨) |

- 7일 구매율 = (같은 세션 구매 + 후속 구매) ÷ C의 cart 수.
- 같은 세션이지만 7일을 넘긴 purchase는 분류에 넣지 않고 `late_same_session_purchase` 플래그로 원장에 남긴다.

**주문·금액**
| 지표 | 정의 | 주의 |
|---|---|---|
| 주문 | 구매가 있는 세션 1개 | 제공자 설명 기반, 1단계에서 확인 |
| 근사 구매액 | 주문 내 purchase 이벤트 price 합 | 실결제 아님, 단위 미상 |

**코호트** (cohort = 첫 주문의 달력 월, 첫 주문 정렬: 주문 시각 → session_key)
| 지표 | 정의 | 주의 |
|---|---|---|
| 달력 월 리텐션 | 코호트 c 사용자 중, 경과 월 m(m ≥ 1)의 달력 월에 **첫 주문이 아닌 주문**이 1건 이상 있는 사용자 비율 | month 0 미표시. **그 달력 월 전체가 observation_end 이전인 칸만** 표시 |
| 고정 추적 누적 재구매율 | 완전 관측 집합 E = 첫 주문 시각 + D일 **<** observation_end인 사용자(D 제안 60일). 재구매율 = **E 중** 두 번째 주문(정렬 규칙상 2번째, 첫 주문과 같은 시각이어도 포함)의 시각 ≤ 첫 주문 시각 + D일인 사용자 수 ÷ E의 사용자 수 | 분자는 반드시 E 안에서만 센다 |
| 신규 구매자 | 관측 기간 안의 첫 주문 사용자 | 관측 시작 전 구매는 알 수 없음(좌측 절단) |
| 첫 구매 카테고리 | 첫 주문 내 purchase_price_sum이 가장 큰 카테고리, 동률 시 category_id 사전순 | 규칙 버전 기록 |

**RFM** (대상: 관측 기간에 `final` 세션 주문이 1건 이상인 구매자. 비구매자는 점수를 매기지 않고 수만 보고)
| 항목 | 정의 |
|---|---|
| 기준 시각 | `observation_end`(배타적 종료 시각, 4.4) |
| R | ⌊(기준 시각 − 마지막 주문 시각) / 1일⌋. **작을수록 좋은 값** |
| F | 주문 수 |
| M | 근사 구매액 합(price 결측 이벤트 제외) |
| 점수 | 각 지표를 좋은 방향으로 정렬한 백분위 순위 `pr = PERCENT_RANK()`로 `점수 = 1 + min(4, ⌊pr × 5⌋)`. R은 값이 작을수록 높은 점수가 되도록 내림차순 정렬 후 적용. **같은 값은 같은 점수** |
| F 예외 | F는 동점이 많을 것으로 예상되므로 1단계 분포 확인 후 고정 구간(예: 1, 2, 3–4, 5–9, 10+)으로 대체할지 결정하고 버전 기록 |
| 세그먼트 | 점수 조합 규칙을 분포 확인 후 확정, `rfm_rule_version`으로 관리 |

### 10.3 3단계 — 데이터 이해와 품질 확인
- 월별 event_type 허용값·비율, 날짜별 이벤트 수(누락·급변).
- `user_session`의 사용자 간 고유성, 세션 길이 분포(경계 허용 범위 결정).
- 다중 purchase 세션의 구조(제공자 주문 규칙과 모순 여부).
- 상품 속성 변동 프로파일(6.2).
- 결측 쏠림, 0원·극단 가격, 과다 이벤트 사용자(봇·테스트 가능성), 내용 동일 행 비율.
- cart 없는 purchase, view 없는 purchase 비율.
- 결과는 “데이터 특성과 분석 반영 사항” 표와 **확정 기준값 목록**(최소 조회 수, 가격대 경계, 사분면 경계, 허용 지연 등)으로 정리한다.

### 10.4 4단계 — 기술 통계와 추이
일별 KPI 추이, 분포(중앙값·사분위수), 요일·시간대 패턴, 급변 지점(원인 미확인 시 그대로 기록).

### 10.5 5단계 — 핵심 분석
1. **퍼널 (Q1):** 도달 퍼널과 첫 이벤트 기준 순서형 퍼널을 함께 제시, 카테고리·가격대·요일로 분해. 카테고리 구매 주기 차이를 문제로 단정하지 않는다.
2. **장바구니 결과 (Q2):** 완전 관측 집합 C 안에서 10.2의 배타적 분류(같은 세션 구매 / 후속 구매 / 미구매)로 집단을 비교한다(가격대, 카테고리, 세션 길이, 담은 상품 수, 시간대). C 밖 cart는 기술 통계로만 보고한다. 생존분석은 확장 과제로 둔다.
3. **카테고리 사분면 (Q3):** 조회 세션 수 × 구매율. 최소 표본 미달 항목은 별도 표시하고 사분면에서 제외.
4. **코호트 (Q4):** 달력 월 리텐션 히트맵 + 고정 추적 누적 재구매율, 첫 구매 카테고리별 비교.
5. **RFM (Q5):** 10.2의 RFM 정의를 따른다(관측 창 = 전체 기간, 구매자만 점수화).
6. **시간 패턴 (Q6):** 요일 × 시간대 히트맵.

### 10.6 6단계 — 결과 검증 (M6 반영)
- **독립 경로 정합성 대조:** 같은 숫자를 다른 테이블 경로로 계산해 비교(예: fct_orders vs fct_events 기준 주문 수).
- **정의 민감도:** 후속 구매 기간(예: 1·7·30일), 순서형 vs 도달 퍼널, 내용 동일 행 포함·제외, 극단 가격 제외 전후.
- **불확실성 표현:** 한 사용자의 여러 세션은 독립 표본이 아니므로 **사용자 단위 클러스터 부트스트랩**으로 비율 차이의 신뢰구간을 계산한다. 시간 패턴처럼 시간 의존성이 있는 비교는 날짜 블록 단위 재표본을 쓴다.
- **효과 크기와 실무적 의미:** 신뢰구간과 함께 차이의 크기를 보고하고, 의미 있다고 볼 최소 차이를 분석 전에 정한다. 대용량에서 작은 차이도 통계적으로 구별될 수 있음을 명시한다.
- **다중 비교:** 카테고리·시간대처럼 많은 비교를 할 때는 비교 수를 기록하고 보정 방법(예: 오발견률 제어)을 적용하거나 탐색적 결과로 표시한다.
- **탐색 결과 재확인:** EDA로 고른 후보는 다른 기간(예: 앞 3개월에서 발견 → 뒤 기간에서 확인)으로 재확인하고, 그래도 일반화 주장은 하지 않는다.
- **심슨의 역설, real 외 데이터 혼입 검사, 이상값 영향 확인.**
- 신뢰구간은 표본 변동만 반영하며 데이터 누락·선택 편향을 해결하지 않음을 보고서에 적는다. 관측 기간 전체를 다루는 기술 통계와 더 넓은 모집단에 대한 추론을 구분한다.

### 10.7 7단계 — 인사이트 카드
| 항목 | 작성 내용 |
|---|---|
| 관찰 | 수치·비교 대상·분모·기간 |
| 근거 | 마트·쿼리·정의서 버전 |
| 해석 | 가능한 원인 후보(확정하지 않음) |
| 확신도 | 높음/중간/낮음과 이유(효과 크기, 신뢰구간, 민감도) |
| 한계 | 없는 정보, 관찰 데이터 한계 |
| 제안 | 행동 또는 원인 확인 실험(A/B 테스트 아이디어) |

“~ 때문이다” 대신 “~와 관련이 있다”로 쓴다.

### 10.8 8단계 — 보고와 공유
1장 요약(핵심 3개), 분석 보고서(질문 → 정의 → 품질 → 분석 → 검증 → 인사이트 → 한계), 대시보드, 재현 자료(SQL·노트북·정의서).

### 10.9 엔지니어링 관점 분석 (비즈니스와 분리)
- 정제 품질(결함 주입 사본 기준): 결함 유형별 **정밀도 = 올바르게 처리한 주입 건수 ÷ 해당 사유로 처리된 전체 건수**, **재현율 = 올바르게 처리한 주입 건수 ÷ 해당 유형 주입 건수**, 정상 행 오격리율 = 잘못 격리된 정상 행 ÷ 결함 없는 행 수. 가격은 플래그를 정답으로 집계한다. **저장 순서 섞기**는 탐지율 대신 **처리 결과 불변성**으로 평가한다. 비교 대상은 섞기 전후의 정제 결과와 마트 계산 결과(9.1의 `eval/` 영역)이며, 의미 있는 컬럼의 행 다중집합으로 비교한다. 파일 경로·`data_origin`·배치 ID 같은 메타데이터 차이는 오류로 보지 않는다.
- 성능: 9.2 조건 포함 결과.
- 스트리밍: 전송 건 분류표, 장애 지점별 결과, 지연.

### 10.10 분석 흐름 요약
```
질문 정의 → 지표 정의서 → 품질 확인·기준값 확정 → 기술 통계·추이
 → 핵심 분석(퍼널 · 장바구니 · 카테고리 · 코호트 · RFM · 시간)
 → 검증(정합성 대조 · 민감도 · 클러스터 부트스트랩 · 효과 크기 · 다중 비교 · 재확인)
 → 인사이트 카드 → 보고서·대시보드·재현 자료
```

---

## 11. 보안·예외 처리

### 11.1 보안
- 비밀값은 저장소에 넣지 않는다. 로컬 `.env`(Git 제외), 클라우드는 Secret Manager + 최소 권한 서비스 계정.
- 서비스 계정 키 파일 사용을 최소화하고 키 없는 인증을 우선 검토한다.
- 클라우드 웹 UI(Airflow, Metabase, Kafka 관리)는 **VM 로컬 주소에만 바인딩**하고 SSH 터널 또는 IAP 터널로만 접속한다. 공개 포트를 열지 않는다.
- 원본·가공 데이터를 공개하지 않고 다운로드 스크립트와 출처만 공개한다.
- 결과물에 개별 사용자 수준 데이터를 노출하지 않는다.

### 11.2 해시의 의미 (L 반영)
다운로드 후 자체 계산한 해시는 **이후 변경 감지용**이다. 게시자가 제공한 신뢰 가능한 체크섬과 비교하지 않는 한 원본의 정본성을 검증했다고 표현하지 않는다.

### 11.3 예외 처리
| 상황 | 처리 |
|---|---|
| 다운로드 중단·손상 | 임시 파일 → 크기·압축 무결성 확인 → 이동, 실패 시 재시도 후 격리 |
| 로컬 메모리 부족 | 실행 서비스 축소, Spark 메모리·파티션 조정, 처리 기간 축소, 사건 기록 |
| 디스크 부족 예상 | Parquet 변환·결함 사본 생성 전 예상 용량 계산, 기준 미달 시 실행 거부 |
| 월별 스키마·허용값 차이 | 적재 실패 처리 후 차이 보고, 임의 변환 금지 |
| 품질 게이트 실패 | 게시 안 함, 직전 게시본 유지, 실패 run 스테이징 보존 후 조사 |
| 스트리밍 장애 | 9.4 장애 모델에 따라 재시작, 결과 ID 집합 대조 |
| Kafka 디스크 증가 | 보존 기간·용량 제한(실험 시간보다 길게) |
| 클라우드 비용 | 예산 알림 수신 시 Airflow DAG 일시 중지 → 실행 중 서버리스 Spark 배치 취소 → **실행 중 BigQuery job 취소** → VM 중지 → 필요 시 실험 스택 destroy (순서대로). VM을 중지해도 영구 디스크·GCS·BigQuery 저장 비용은 계속 발생하므로, 중단이 길어지면 필요한 데이터를 내보낸 뒤 디스크·버킷·데이터셋을 삭제한다 |
| Terraform 상태 불일치 | 원격 상태 잠금, 수동 변경 금지, `plan`으로 확인 후 정리 |

---

## 12. MVP와 제외 범위

### 12.1 로컬 MVP (1차 완성 조건)
- 2019년 10월: 수집·보존·날짜 분할·정제·silver, 결함 주입 사본(1~2일치, 제안) 평가.
- PostgreSQL: 하루치로 시작해 실측 후 확장. 스타 스키마(dim_date, dim_time, dim_category, dim_user, dim_product, dim_product_attr_combo, fct_events, fct_sessions, fct_orders, fct_order_items) + 연습용 `lab.dim_product_scd2` fixture(방법 A·B) + 마트(daily_kpi, funnel_reach, funnel_ordered, cart_abandonment, category_performance).
- Airflow `monthly_split`, `daily_batch`(검증 후 게시)로 10월 backfill, 이어서 `rebuild_period_marts`.
- Kafka 재생 → Structured Streaming → 멱등 sink, 장애 주입 지점 1~3 실험.
- 분석: Q1~Q3 전 과정(10장 1~8단계) 보고서.
- 품질·결함 주입 평가·성능·스트리밍 리포트, README, 아키텍처·데이터 모델 그림.

### 12.2 확장
- 전체 기간, 코호트·RFM·시간 패턴(Q4~Q6).
- 클라우드 배포(7단계), BigQuery 전체 기간, 로컬 vs 클라우드 비교.
- CI(dbt 테스트, Terraform 검사).

### 12.3 제외
Kubernetes, 관리형 Airflow, 다중 클라우드, 머신러닝 모델, 합성 데이터로 규모 확대(증강), 결함 사본·재생 데이터 기반 비즈니스 결론, 원본 재배포.

---

## 13. 개발 단계 (게이트 방식, M10 반영)

### 13.1 게이트 종류
- **우회 불가 게이트:** 데이터 정확성(행 수 대조, ID 고유성, real 외 데이터 혼입 0, 게시 전 테스트), 보안(비밀값, 공개 포트), 스트리밍 중복·누락 판정. 통과 전에는 다음 단계로 넘어가지 않는다. 예외는 14.2에 정한 **승인된 단계 재배치**(예: 스트리밍을 클라우드 이후로 이동)뿐이며, 이때도 옮겨진 단계의 우회 불가 게이트는 그대로 적용한다.
- **축소 가능 게이트:** 성능·규모 목표(처리 기간, 처리 속도). 통과하지 못하면 목표를 줄이고 사유를 기록한 뒤 진행할 수 있다.

### 13.2 단계표
기간은 투입 시간이 정해지지 않아 확정하지 않는다.

| 단계 | 학습 목표 | 내용 | 통과 조건 (우회 불가 / 축소 가능) | 실패 시 |
|---|---|---|---|---|
| 0. 준비 | — | Docker 설치, 버전 호환표(후보 버전)·lock(8.2), 0단계 smoke test(9.5), 메모리 기준 측정 | 불가: 0단계 smoke test 통과, 비밀값 검사 | 버전 조합 재선정 |
| 1. SQL + Python | SQL·Python | 10월 수집, 날짜 분할, 프로파일링(10.3), 지표 정의서 v1 | 불가: 행 수 대조·ID 고유성 / 축소: 프로파일 범위 | 샘플 축소 |
| 2. 데이터 모델링·DW | 모델링·DW | PostgreSQL + dbt 스타 스키마(하루치), SCD2 fixture, 검증 후 게시 | 불가: 6.6 테스트, 게시 실패 시 직전본 유지 확인 | 모델 단순화 |
| 3. Airflow | 배치 | monthly_split, daily_batch(초기 Python 처리 가능), backfill | 불가: 멱등성(같은 날짜 2회 동일), 게이트 실패 시 미게시 | 태스크 축소 |
| 4. Spark | 대용량 | 분할·정제를 Spark로(real 전체 기간 목표), 결함 fixture 정답 확정·결함 주입 사본 평가, 기간별 성능 실험 | 불가: 결함 사본 재현성(행 다중집합), 결함 정밀도·재현율 산출 / 축소: 처리 기간 | 처리 기간 축소 |
| 5. Kafka | 스트리밍 | 재생기, 멱등 sink, 늦은 이벤트 격리, 장애 주입 1~3 | 불가: 9.4 합격 판정 / 축소: 전송 속도 | 속도 하향 |
| 6. 분석 | 분석 | 10장 1~8단계(Q1~Q3 우선) | 불가: 수치 재현, real 외 데이터 혼입 0, 10.6 검증 기록 | 질문 재정의 |
| **로컬 MVP 완료** | | 12.1 전체 | | |
| 7. 클라우드 (확장) | 배포 | bootstrap → 실험 스택 apply → 1일치 실행 → destroy, 비용 기록 | 불가: F-16, 비밀값·공개 포트 점검, 비용 상한 / 축소: 실행 범위 | 범위 축소·중단 |

- 6단계 분석은 2단계 마트가 생기면 작은 범위(Q1 퍼널)부터 먼저 시작할 수 있다.
- 1~3단계는 Spark 없이 진행 가능하도록 해, 어려운 기술 때문에 전체가 멈추지 않게 한다. 다만 우회 불가 게이트는 그대로 적용한다.

---

### 13.3 v16 실행 범위 개정 — 클라우드 직전 3일 경로 (사용자 직접 승인, 2026-11-23)
클라우드 직전 마지막 단계는 **6단계(분석)**이며, 완료 조건은 아래로 조정한 12.1 로컬 MVP다. 아래 "제외"는 후속 backlog가 아니라 **이번 실행 범위에서 빠진 항목**이다. 어떤 단계의 선행 조건이나 완료 조건도 되지 않는다.

**제외 (구현·시험 모두 하지 않음)**
| # | 항목 | 원 위치 |
|---|---|---|
| X1 | Q4~Q6(코호트·RFM·시간 패턴), 기간 마트 `mart_cohort_retention`·`mart_rfm`·`mart_time_pattern` | 10.1, 6.5, 12.2 |
| X2 | Spark 전체 기간(7개월) 처리와 추가 원본 다운로드. Spark 범위는 2019년 10월만 | 13.2 4단계, 9.2 |
| X3 | 9.2 다조건 성능 실험(1일·7일·1개월·여러 달, 파티션·셔플 설정, 로컬 vs 서버리스, 조건별 반복·분산). 대신 측정 조건을 기록한 비교 1회(CSV 직접 vs Parquet)만 한다 | 9.2, F-15 |
| X4 | `weekly_maintenance` DAG(파일 병합, 보존 기간 정리, 세대 토픽·후보 스키마 삭제). 이번 경로에서는 `prev_*`·lake 버전·토픽을 **삭제하지 않고 모두 보존**한다 | 9.3, 9.4 |
| X5 | Metabase 대시보드 전체(5.4의 7페이지). 결과는 보고서와 재현 쿼리로 제공 | 5.4, 8.1 |
| X6 | 10.6 고급 검증: 사용자 단위 클러스터 부트스트랩, 날짜 블록 재표본, 효과 크기 사전 기준, 다중 비교 보정, 다른 기간 재확인. 많은 비교는 "탐색적 결과"로 표시만 한다 | 10.6 |
| X7 | 1단계 진단 backlog(RSS matrix 27/9, bounded 50k, 통합 CODEPASS, 15M 첫 실패 원인) | 1단계 기록 |
| X8 | CI 도입, 문서 미관 정리, 아키텍처·데이터 모델 그림, README 확장(실행 방법 최소 갱신만 함) | 12.1, 12.2 |
| X9 | 실데이터 날짜 결함 주입 사본(10월 1~2일 복사)과 `fault_eval` DAG, 실데이터 사본 기준 평가 리포트 | 9.1, 10.9 |
| X10 | 9.4 중 반복·장시간 실험: 주입 지점별 3회 이상 반복, 결함 변형 탐지 100개 스트림·무작위 500 스트림의 실구성 재현, 여러 파티션 처리량 시험, 두 세대 전체 재생 시험, `withWatermark` 별도 실습 | 9.4 |

**유지 (우회 불가, 축소하지 않음)**
- 1~3단계: 행 수 대조(원본 = bronze + 격리, silver·DW 대조), ID 고유성, real 외 데이터 혼입 0, 게시 전 테스트(6.6), 게시 실패 시 직전 게시본 유지, 같은 날짜 2회 실행 결과 동일, 게이트 실패 시 미게시, 비밀값 비노출·공개 포트 0, 원본 보존, 실데이터 실행 권한과 재시도는 13.5 운영 방식을 따름.
- **4단계 정확성 요소**: 작은 고정 fixture에 결함 6종을 `hash(seed, source_event_id)`로 주입하고, 결함별 기대 처리 결과(정답)를 확인한다. **정밀도·재현율과 정상 행 오격리율은 이 fixture 사본에서 산출**한다. 같은 seed로 2회 실행해 행 다중집합이 같은지(재현성) 확인한다. fault 데이터가 real DW에 들어가지 않는지 음성 시험 1건을 한다(기존 쓰기 정책 재사용). Spark로 처리한 10월 bronze·silver 행 수는 1~2단계 결과와 일치해야 한다.
- **5단계 정확성 요소**: 장애 주입 지점 1·2·3을 **각 1회** 실행한다. 매회 독립 참조 계산과 비교해 다음이 모두 맞아야 한다: 레코드별 분류, 수용 이벤트 ID 집합(중복 0·누락 0), 창 집계, 최종 경계, 확정 창 불변, finalize 후 새 배치 거부. 고정 기대값 fixture(사람이 기대 결과를 직접 적은 사례)는 유지한다. 세대 분리는 "다른 세대 메시지가 섞이면 sink가 중단" 시험 1건으로 확인한다. 장부 연속성(틈·겹침 0)도 유지한다.
- 6단계: Q1~Q3, 수치 재현(재현 쿼리), real 외 혼입 0, 10.6 중 독립 경로 정합성 대조와 정의 민감도 1개 이상(예: final vs all_states, 또는 순서형 vs 도달 퍼널), 이상값 영향 확인 1개.

**v15 대비 필수 요소에서 달라진 점(그대로 기록)**
- 4단계: 정밀도·재현율을 **실데이터 날짜 사본이 아니라 fixture 사본**에서 산출한다. 정제 규칙의 정답 확인은 같지만, 실데이터 분포에서의 오격리율은 측정하지 않는다.
- 5단계: 주입 지점마다 **1회**만 실행한다(v15 제안값은 3회 이상). 지점별 경로는 모두 확인하지만, 비결정적 타이밍 차이를 반복으로 잡는 능력은 줄어든다.

**자원·운영 범위 (이번 경로의 로컬 설치·서비스)**
- 새 비용은 0이다. 다만 비용이 0이라고 해서 모든 운영 권한이 생기는 것은 아니다. 다음 범위만 허용한다.
- Airflow·Spark(Java 포함)·Kafka는 프로젝트 전용 격리 환경(전용 venv 또는 고정 digest 컨테이너)에 설치한다. 시스템 전역 패키지나 sudo가 필요하면 멈추고 보고한다.
- 웹 UI와 브로커는 127.0.0.1에만 바인딩하고, 공개 포트는 열지 않는다. 비밀값은 `.env`의 변수 이름으로만 다룬다.
- 기존 PostgreSQL(`elp-stage0-postgres-1`)은 재사용만 하고 중지·재생성하지 않는다. 기존 사용자 서비스와 다른 프로젝트 프로세스는 건드리지 않는다.
- **메모리 예산 (v16.1, 사용자 승인 자원 정책으로 개정)**. 정본은 `resource-policy-development-first.md`(총괄 기록)이고, 이 항목은 그 요약이다. 앞선 "합계 ≤ MemAvailable의 70%" 규칙과 ALF-V16-133-C1 r2의 예산식·예비분 규칙은 이 항목으로 대체한다. 이미 동결한 패킷이나 과거 허가에는 소급 적용하지 않는다.
  - A = 실행 직전 WSL MemAvailable, T = MemTotal. 시스템·다른 프로그램 여유 S = max(4 GiB, T/4)
  - 기존 PG 증가 예비분 = max(1 GiB, 연결 수 × work_mem × 4 + maintenance_work_mem). 과거 peak − current를 무기한 예비분으로 잡지 않는다.
  - 다른 실행 중 서비스 증가 예비분은 합계 1 GiB. 현재 사용량은 A에 이미 반영돼 있으므로 다시 더하지 않는다.
  - 새 실행 묶음의 상한 = min(8 GiB, A − S − 두 예비분)을 GiB 단위로 내림한 값. 강제 cgroup 상한으로 걸고, 실제로 그 cgroup에 속했는지 확인한다. 무거운 작업은 동시에 시작하지 않는다. 고정 4 GiB를 필수값으로 두지 않는다.
  - 설치는 엔진 실행과 분리해 순서대로 하고, 우선 1 GiB 상한으로 시도한다.
  - swap 0과 그룹 OOM 보호는 유지한다. 부하 중 MemAvailable이 3 GiB 미만이면 다음 배치·태스크를 시작하지 않고, 안전한 경계에서 멈춘다.
  - WSL의 여유 메모리가 Windows 전체 여유와 같지는 않다. 따라서 "다른 프로그램에 영향 없음"을 보장하지 않는다.
- 서비스는 단계 작업이 끝나면 정지하고, 무엇을 남겼는지 보고한다. 중복된 프로젝트 전용 유휴 UI·API는 소유와 활성 작업을 확인한 뒤 정상 종료할 수 있다. 다만 사용자가 조회할 UI는 최소 1개 남긴다. 기존 PG와 다른 프로그램의 설정·프로세스는 바꾸지 않는다. 상시 서비스를 추가로 기동할 때는 총괄에 보고한다.

### 13.4 진행 현황 (2026-11-25 기준, 기록용)
이 절은 **사실 기록**이다. 단계 통과 판정이나 실행 허가를 뜻하지 않는다. **사용자 작업 순서: 5단계 완료를 총괄이 직접 알린 뒤 데이터 적재가 정상인지 먼저 확인하고, 그 전에는 6단계 대시보드 관련 구현·배정·준비를 시작하지 않는다.** 이 순서 지시는 실데이터 실행 허가를 대신하지 않는다. 기준 저장소: main `8c3e217`(PR #88). 실데이터 실행은 모두 고정 실행 패킷과 총괄 1회 결정으로 했고, 실패한 실행은 증거를 보존한 채 HOLD하며 자동 재시도하지 않았다.

| 단계 | 상태 | 확인된 결과 | 남은 필수 항목 |
|---|---|---|---|
| 0 준비 | 완료 | Docker, uv/Python 3.13, PostgreSQL 18.7, lake_io, gitleaks | — |
| 1 수집·분할 | 완료(gate PASS, PR #36) | 10월 42,448,764행 = bronze 42,448,764 + 격리 0, 31파티션, 프로파일·지표 정의서 v1 | — |
| 2 DW(하루치) | 완료 | 스타 스키마 모델 14개, dbt 검사 85건, SCD2 A/B fixture, 원자 게시와 실패 보호, 실데이터 2019-10-01 영속 첫 게시(run `stage2-d20191001-002`, 1,244,245행) | — |
| 3 Airflow | **진행 중** | `daily_batch`·`monthly_split` DAG(PR #52~#54), 날짜별 명시 입력, 증분 게시와 게시 문맥(PR #57~#63). 실데이터 게시: 10-02(`stage3-d20191002-003`, 1,191,328행), 10-03(`stage3-d20191003-001`, 1,127,303행, TaskRunner 하루 실행) | 10-04는 HOLD(아래). 10-04~10-31 backfill, 같은 날짜 2회 동일 확인, 실제 scheduler 경로 |
| 4 Spark | **진행 중** | 결함 fixture 6종과 명시 silver 모드(PR #64). Spark 4.3.0/Java 21 소규모 실행 8건 PASS(합성 기능 확인이며 4단계 전체 통과는 아님) | Spark 10월 분할·정제와 대조, 정밀도·재현율 산출, 2회 재현, real 혼입 음성 시험, CSV vs Parquet 비교 1회 |
| 5 Kafka | **진행 중(합성 단계)** | 분류·연속 구간 검사, PG 트랜잭션 저장, 정수 µs 시각, wire 바이트 보존, 원문 선게시와 재사용, checkpoint 시작·복구 판정, 유한 재생기·producer 기록, 종료 offset 관측, 독립 참조 검사 연결(PR #65~#88). broker·connector 설치·검증 완료. 실제 합성 producer 2건 전송·ACK 2건, Admin 종료 위치 2, 디스크 기록과 유한 Spark 배치 key/value 바이트 일치, 원 launcher exit 0 및 소유 프로세스 회수 확인(PR #87, `S5-PRODUCER-native-001-parent-recovery.json`). 이는 producer 배치 한정 성공이며 전체 스트리밍·복구 통과가 아니다 | 장애 주입 1~3 각 1회 실행과 9.4 합격 판정(복구 실행기는 필수 연결 구현 중, 미완료/HOLD) |
| 6 분석 | 미착수 | — | Q1~Q3, 재현 쿼리, 정의 민감도 1개, 이상값 영향 1개 |

**2019-10-04 실행 이력 (모두 HOLD, 허가 소진)**
| 시도 | 결과 | 데이터 처리 |
|---|---|---|
| 007 | Airflow 3.4.0이 `depends_on_past=True` DAG에서 `--reprocess-behavior none`을 거부 | 시작 전 종료 |
| 008 | 실제 scheduler·backfill 실행 중 4 GiB 묶음 상한 OOM | 당시 미게시와 보호 객체 유지를 제한적으로 대조한 기록이 있다. 전체 행 내용이나 현재 상태까지 검증한 것은 아니다 |
| 009 | 같은 조건에서 다시 4 GiB OOM(약 52초). 하루치 원문 전체를 리스트로 모으는 경로가 원인 후보로 지목돼 배치 단위 처리로 바꿈(PR #63). 특정 구성 요소가 원인이라고 확정하지는 않음 | 008과 같음 |
| 010 | backfill 이전 읽기 전용 검사에서 실패 | 처리 0, DagRun·TI·Backfill 0 |

- 과거 실패, HOLD, 허가 소진 기록은 그대로 보존한다. 10-04는 13.5의 새 운영 방식을 적용한 **새 작업**으로 재처리하고, 그 전에 현재 게시 상태를 읽기 전용으로 대조한다. 13.3의 개정된 메모리 예산을 적용한다.

**v16 이후 확정된 세부 계약 (알프 확정, Veri 검토 없음)**
| 문서 | 내용 |
|---|---|
| `ALF-S5-WIRE-001` r4 | 재생 메시지 JSON 키 9개와 타입, 판정 순서(원문 보존 → topic 세대 → payload 세대 → malformed → future/duplicate/late/accepted), 내부 시각은 정수 µs, bronze_stream 불변 파티션 `rg=….b=….kp=…`, 재호출 시 동등성 확인 후 재사용, 재생 시각 `T0 + floor((orig − t0) × den / num)`, Kafka key = canonical session_key UTF-8 |
| `ALF-S5-CKPT-001` r2 | checkpoint·serving·manifest의 identity 짝 판정, `start_intent`를 먼저 COMMIT, intent는 있는데 Spark 메타데이터가 없으면 HOLD 후 새 세대, 장부와 checkpoint는 `L = C` 또는 `L = C + 1`만 복구 허용(커밋이 없는 쪽은 −1) |
| `ALF-S5-PRODMAN-001` | producer manifest의 `source_range`(bronze run, 파티션 버전, 기존 input fingerprint, 원래 시각 구간, 순서, 선택 수, ID 해시), attempt·ack·error·end 기록, manifest는 PASS를 선언하지 않음, end가 없으면 미완료로 보고 새 세대로 |
| 3단계 결정 | `range_end_date` = 승인 적재 범위의 끝(2019-10-31), 날짜별 명시 입력 매핑(없으면 fail closed), 같은 날짜 재게시 전 활성 silver 동등성 확인, 빈 새 metadata와 미게시 날짜에 한해 `--reprocess-behavior failed` 허용, 날짜 순서는 DW 게시 상태로 검사 |

원문 파일은 `docs/stage5/`에 함께 둔다.

### 13.5 운영 방식 전환 — 실무형 (사용자 결정, 2026-11-25)
실행 승인과 세부 계약 방식이 실무보다 무겁다는 판단에 따라 아래처럼 바꾼다. 총괄 영향 보고(`operations-transition-impact.md`)의 권장안 6개를 사용자가 모두 채택했다. **이미 끝난 실행, 동결된 패킷과 결정, 실패 증거에는 소급하지 않는다.**

| # | 항목 | 이전 | 이후 |
|---|---|---|---|
| 1 | 실데이터 실행 권한 | 실행마다 고정 패킷과 총괄 1회 결정. 실패하면 허가 소진 | **앞으로의 실행 경로부터** 대상, 명령, 자원(13.3), 동시성, 결과 검증 범위를 명시한 운영 설정으로 상시 허가한다. 기존 동결 실행기와 증거는 보존한다. 범위형 허가의 구체 설정은 총괄이 발급하고, 발급 전에는 기존 방식이 유효하다 |
| 2 | 자동 재시도 | 금지(`retries=0`) | 멱등성이 검증된 경로의 **일시적 실패에만** 횟수와 지연을 제한해 재시도한다. 입력 오류, OOM, 결과 불명은 재시도하지 않고 구분해 보고한다. 현재 진행 중인 작업에 한꺼번에 적용하지 않는다 |
| 3 | COMMIT 결과 불명 | HOLD | **변경 없음.** 상태 조회와 일관성 대조 전에는 재게시하지 않는다 |
| 4 | 2019-10-04 | 실행 007~010 HOLD | 과거 기록은 보존하고 새 작업으로 재처리한다(13.4) |
| 5 | 5단계 복구 실행기 | HOLD 중심 설계 | 현재 범위로 마무리한 뒤 안전한 경계에서 전환한다. 계획된 장애 후 재개와 일반 자동 재시도는 구별한다 |
| 6 | 세부 규칙의 결정 위치 | 알프가 판본과 SHA를 붙인 계약 문서로 확정 | 기술 세부는 데브가 기존 요구와 데이터 의미 안에서 **코드, 시험, PR**로 정하고 설명한다. 알프는 업무 의미, 수락 기준, 범위 변경을 맡는다. 기존 계약 문서(WIRE, CKPT, PRODMAN 등)는 역사 기록으로 보존하고, 그 의미를 바꿀 때는 영향 보고를 먼저 한다 |

**그대로 유지하는 것**
- 행 수, ID, 누락·중복, real 혼입 검사
- 게시 실패 시 직전 게시본 유지
- 비밀값 비노출, loopback 바인딩
- 기존 PostgreSQL과 다른 프로그램 보호
- 파괴적 조치와 새 비용 발생 전 사용자 승인

범위형 허가가 생겨도 도구 승인과 보호 파일 제한은 풀리지 않는다.
- 이 절과 충돌하는 이전 문구(예: 11장, 8.5의 "자동 재시도 없음")는 **앞으로의 실행에 한해** 이 절을 따른다. 8.5의 저장 공간 검사 실패는 일시적 실패가 아니므로 재시도 대상이 아니다.

---

## 14. 검증 계획과 중단 기준

### 14.1 검증 항목
| 영역 | 방법 | 기준 (제안) |
|---|---|---|
| 원본 변경 감지 | raw 해시 재확인 | 변경 0건 |
| 적재 정확성 | 원본 행 수 vs bronze + 격리, source_event_id 고유성 | 완전 일치, 중복 0 |
| 결함 사본 재현성·분리 | 정규화 행 다중집합 비교, DW 팩트·마트의 fault_test·replay 행 수 | 일치, 0건 |
| 정제 품질 | 결함 유형별 정밀도·재현율, 정상 오격리율 | 목표치는 fixture 결과 확인 후 설정 |
| DW 정확성 | 6.6 테스트, 표본 수작업 대조 | 전부 통과 |
| 배치 멱등성·게시 | 같은 날짜 2회 실행 비교, 실패 주입 시 게시본 유지 | 동일, 유지 |
| 스트리밍 정확성 | 9.4 장애 지점 1~3, 독립 참조 계산 대조(분류·ID 집합·창 집계·경계·확정 창), 고정 fixture | 9.4 합격 조건 전부 |
| 분석 신뢰성 | real 외 데이터 혼입 검사, 10.6 검증 기록 | 혼입 0, 기록 존재 |
| 성능 | 9.2 조건 포함 측정 | 조건·분산 기록 |
| 배포 | F-16 | 실험 스택 잔여 0 |
| 비용 | 예산 대비 사용액, 한도 설정 확인 | 상한 이내 |

### 14.2 중단·전환 기준
- 로컬에서 Kafka + Spark Streaming + sink 동시 실행이 메모리 실측상 안정적이지 않으면 → 전송 속도·데이터 범위를 줄인다. 그래도 안 되면 스트리밍 실험을 클라우드 VM으로 옮기는 **예외 경로**를 쓴다. 이 경우 ① 로컬 MVP 정의에서 스트리밍을 빼고 “스트리밍 제외 로컬 MVP”로 갱신, ② 스트리밍은 7단계 이후 별도 단계로 재배치, ③ VM 크기는 로컬 실측 대신 작은 VM에서 시작해 단계적으로 측정·조정, ④ 우회 불가 게이트(9.4 합격 판정)는 그대로 적용한다.
- 우회 불가 게이트를 통과하지 못하면 다음 단계로 가지 않는다(위 예외 경로의 승인된 단계 재배치는 제외). 축소 가능 게이트에서 막히면 목표를 줄여 진행하고 회고에 기록한다.
- 클라우드 비용이 예산 상한에 다가가면 11.3 종료 절차를 실행한다.
- 분석 질문이 데이터 한계로 답할 수 없으면 질문을 바꾸고 한계를 기록한다.

---

## 15. 착수 전 결정 사항

1. Docker 설치 방식(Docker Desktop + WSL 연동 vs WSL 내부 Docker Engine).
2. Kaggle 계정 사용 여부 또는 안내된 월별 파일 직접 다운로드.
3. 결함 주입 사본에 쓸 날짜(제안: 10월 중 1~2일).
4. 로컬 Spark 성능 실험의 처리 기간 상한(1일 → 7일 → 1개월 → 여러 달, 측정 후 결정).
5. (확정됨) 스트리밍 sink는 로컬·클라우드 모두 PostgreSQL serving. 클라우드 VM 크기는 5단계 로컬 실측 peak로 정하되, 14.2 예외 경로에서는 작은 VM부터 단계적으로 측정한다.
6. 클라우드 결제 계정 연결 시점, 월 예산 상한, 지역.
7. 결과물 공개 범위.
8. 주당 투입 가능 시간.

---

## 16. 참고 자료

[1] eCommerce behavior data from multi category store (Kaggle, REES46): https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store
[2] Google Cloud — Try BigQuery using the sandbox: https://docs.cloud.google.com/bigquery/docs/sandbox
[3] dbt — Snapshots: https://docs.getdbt.com/docs/build/snapshots
[4] Google Cloud — Create, edit, or delete budgets and budget alerts: https://docs.cloud.google.com/billing/docs/how-to/budgets
[5] Google Cloud — Serverless for Apache Spark overview: https://docs.cloud.google.com/managed-spark/docs/serverless-overview
[6] Google Cloud — Run Managed Service for Apache Spark workloads with Managed Airflow (DataprocCreateBatchOperator): https://docs.cloud.google.com/composer/docs/composer-3/run-dataproc-workloads
[7] Apache Spark — Structured Streaming Programming Guide: https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html
[8] Google Cloud — Copy, rename, and move objects: https://docs.cloud.google.com/storage/docs/copying-renaming-moving-objects
[9] MinIO 공식 저장소(보관 처리, README에 “THIS REPOSITORY IS NO LONGER MAINTAINED.”): https://github.com/minio/minio

[3]·[4]·[5]·[7]은 v1 검토자(Veri)가 확인 근거로 제시한 문서이며, 세부 동작은 구현 착수 시 해당 버전 문서로 다시 확인한다.

---

## 부록 A. v1 → v2 변경 내역

| 검토 항목 | 반영 위치 | 요약 |
|---|---|---|
| H1 이벤트 식별자 부재 | 2.2, 6.1, 7.1, F-03·F-05 | source_event_id·synthetic_event_id 정의, 내용 동일 행은 플래그만 |
| H2 SCD2 근거 부족 | 2.2, 6.2, 6.6 | 관측 속성 이력과 연습용 SCD2 fixture 분리, timestamp 기반 snapshot, 1:1 매칭 테스트 |
| H3 체크포인트 보장 한계 | 9.4, F-08 | 멱등 upsert sink, 배치 기록, 장애 모델·주입 지점, ID 집합 대조 |
| H4 워터마크 자동 격리 오해 | 9.4, F-09 | 이벤트 시간 진행 기준 명시적 격리, 전송 건 분류표, 종료 절차 |
| H5 날짜 경계 | 4.4, 9.1, 9.3 | UTC, 세션 시작일 귀속, 경계 재처리, 누적 속성 규칙, 세션 키 고유성 확인 |
| H6 게시 전 검증 | 4.2, 9.3, F-13 | run별 스테이징 → 테스트 → 게시, max_active_runs=1, 공유 차원 직렬화 |
| H7 전환율 분자·분모 | 6.5, 10.2, 10.5 | 전체 세션 분모, 조회 세션 기준 분리, 도달/순서형 퍼널 분리, 같은 상품 조건, 카테고리 귀속 |
| H8 클라우드 스트리밍 위치 | 0.3, 8.3 | VM의 Spark Streaming 컨테이너, GCS 체크포인트 |
| M1 메모리 | 2.3, 13.2 | 실측 기록 게이트, PostgreSQL 하루치 시작, collect 금지 |
| M2 버전 | 8.2, 9.5, F-18 | 호환표·lock·smoke test를 0단계 필수 산출물로 |
| M3 증강 정의 | 9.1, F-04 | 세션 수 기준 배수, 행 집합 해시, 날짜 경계, clean/faulty 분리 |
| M4 결함 manifest | 9.1, 7.1, 10.9, F-06 | 한 행 1결함, 정답 fixture, 정밀도·재현율, 필수값 결측 규칙 추가 |
| M5 코호트·RFM | 10.2, 10.5 | 달력 월 리텐션과 고정 추적 누적 분리, month 0 제외, RFM 기준일·방향·동점·비구매자 |
| M6 통계 | 10.6 | 클러스터·블록 부트스트랩, 효과 크기, 다중 비교, 재확인, 용어 변경 |
| M7 주문 상품 | 6.4, 6.5 | purchase_event_count 등 관측 사실 이름, 고정소수점 |
| M8 Terraform | 8.4, F-16 | bootstrap/실험 스택 분리, 삭제·잔존 목록 |
| M9 비용 | 2.4, 8.3, 11.3 | 실제 제한 장치와 종료 절차 |
| M10 게이트 우선순위 | 13.1, 13.2, 14.2 | 우회 불가/축소 가능 구분, 분석을 클라우드 앞으로 |
| L 참조 번호 | 7장 | 정제 규칙 참조 6.5 → 7.1로 정리(정제 규칙은 7.1, 6.5는 분석 마트) |
| L 이벤트 허용값 | 2.2, 10.3 | 월별 허용값 확인 |
| L 퍼널 역전 규칙 | 6.6 | 도달(역전 가능)과 순서형(역전 시 오류) 분리 |
| L 성능 측정 | 9.2, F-15 | 측정 조건·반복·분산 기록, 성능 우위 주장 제한 |
| L 기준값 확정 시점 | 10장 서두, 10.3 | 품질 확인 단계에서 확정·버전 기록 |
| L 해시 의미 | 11.2 | 변경 감지용으로 한정 |
| L 비밀값·접속 | 8.3, 11.1 | Secret Manager 우선, 로컬 바인딩 + 터널 |
| L 장비 수치 | 2.3 | 확인 기록으로 표기, 착수 시 재측정 |

---

## 부록 B. v2 → v3 변경 내역 (Veri 2차 검토 반영)

| 검토 항목 | 반영 위치 | 요약 |
|---|---|---|
| H-A 경계 선갱신으로 집계 누락 | 9.4 sink 트랜잭션 | 이전 경계로 판정 → 이번 배치가 바꾼 모든 창 재집계 → 경계 갱신 → 새로 닫힌 창 확정 순서로 고정 |
| H-B 마지막 창 미확정 | 9.4 종료 | 끝 오프셋 소비 확인 후 경계를 마지막 accepted 창의 종료 시각까지, 단일 트랜잭션·멱등 |
| H-C 합격 판정의 구현 의존 | 9.4 합격 판정, F-08~F-10 | `(topic, partition, offset)` 레코드 단위 분류, 원문·장부 오프셋 범위만 쓰는 독립 참조 계산, ID 차감 방식 폐기 |
| H-D 배치 내 판정 순서 | 9.4 수신 레코드 분류 | 배치 시작 경계를 배치 전체에 적용, 최대 시각은 accepted만, 경계 단조 증가, 단일 writer, 커밋 실패 전파, 드라이버 단일 최종 트랜잭션 |
| H-E 날짜 경계·게시 범위 | 4.2, 4.4, 9.3 | event_date와 session_start_date 분리, 세션 인덱스, affected_sessions/dates, 세션 상태(open/final/incomplete_at_boundary)와 분석 포함 정책 |
| H-F 재구매율 분자 | 10.2 | 완전 관측 집합 E 안에서만 분자·분모 계산, observation_end 정의 |
| H-G SCD2 과거 보정·누적 게시 | 6.2, 9.3 | 늦은 과거 변경은 snapshot 범위 밖 명시, 전체 이력 재구축(방법 B) 추가. 게시는 변경 파티션 병합으로 확정, live 차원 검증 전 수정 금지 |
| 중간: 중복 vs late 순서 | 9.4 | duplicate를 late보다 먼저 판정 |
| 중간: future 분류·레코드 키 | 9.4, F-09 | future 포함, 수신 레코드 키, ack/시도 구분 |
| 중간: 지표 키 | 9.4, F-10 | (window_start, metric, dim) |
| 중간: serving 영구 저장·실행 세대 | 8.3, 8.4, 9.4 | serving DB 영구 디스크, 체크포인트와 같은 run_generation |
| 중간: serving→BigQuery 멱등 | 8.3 | 확정 창만, 구간 교체, export_batch_id, ops_stream 분리 |
| 중간: 상품 관측 구간 | 6.2, 6.4 | 속성 조합 키로 직접 연결, 연속 구간(A→B→A)은 보고용 |
| 중간: 후속 구매 | 10.2 | 첫 cart 기준, 배타적 우선순위, 추적 불완전 분리 |
| 중간: 카테고리·가격대·시간대 귀속 | 10.2 | 귀속 규칙 고정 |
| 중간: 부분 월·RFM 세부식 | 10.2 | 완전 관측 월만, R 일수·PERCENT_RANK 점수 함수·동점 처리, 비구매자 제외 |
| 중간: precision/recall | 10.9 | 공식 수정, 저장 순서 섞기는 불변성 평가 |
| 중간: 원본 레코드 번호·복원 추출 | 6.1, 9.1 | 단일 스트리밍 리더로 논리 레코드 번호, 슬롯 방식 결정적 추출, batch ID 규칙 |
| 중간: smoke test와 단계 충돌 | 9.5, 13.2 | 기술별 착수 단계로 smoke test 분리, catchup·depends_on_past 명시 |
| 중간: VM 크기 예외 경로 | 14.2, 15 | 작은 VM 단계 측정, MVP 정의 갱신 규칙 |
| 중간: bootstrap 최초 절차 | 8.4 | 로컬 상태 apply → 상태 이전 → 배포 계정 실행 |
| 낮음: 아키텍처 그림 serving | 0.3, 8.3 | 추가 |
| 낮음: 재생 이벤트 유효 기간 | 9.4 | 원본 관측 기간 검사 비적용 명시 |
| 낮음: 행 다중집합 | F-04 | 정의 수정 |
| 낮음: data_origin 일관성 | 6.4 | real 팩트에도 컬럼 유지·테스트 |
| 검산 | 9.4, sim/ | 반례 재현·해결 확인, 무작위 500개 스트림 불일치 0, 결함 3종 탐지 100/100 (논리 모델) |

---

## 부록 C. v3 → v4 변경 내역 (Veri 3차 검토 반영)

| 검토 항목 | 반영 위치 | 요약 |
|---|---|---|
| V3-H1 상태 전이 세션이 영향 범위에서 빠짐 | 4.4, 4.2 | affected_sessions = 새 이벤트 세션 ∪ 상태 전이 세션, final = K일 기준 잠정 완결, 재개방 규칙·플래그, session_index를 게시 트랜잭션에서 갱신·재구축 태스크, 필수 시험 4종 |
| V3-H2 부분 후보로 파티션 전체 교체 위험 | 9.3 | 테이블별 교체 계약 표, 후보 행과 별도인 삭제 대상 키 목록, 합성 뷰 기반 마트 전체 재집계, B 보존·주문 소멸 시험 |
| V3-H3 finalize 이후 계약 모순 | 9.4 종료 | 캡처한 배타적 끝 오프셋까지 장부가 빈틈 없이 덮는지 확인, query 정지, finalized 세대는 새 배치 거부, 새 재생은 새 세대, 기존 배치 재호출 skip |
| V3-H4 수신 시각 재생성 | 9.4 구성 | 수신 시각 = Kafka LogAppendTime(레코드에 저장), 참조 계산 입력에 포함, 벽시계 변화 불변 시험 |
| V3-H5 장바구니 결과 의존 절단 | 10.2, 10.5, 6.5 | 완전 관측 집합 C를 먼저 고정하고 그 안에서만 분류·비교, C 밖은 기술 통계 |
| V3-M1 검사기 사각지대 | 9.4 합격 판정, sim | 최종 경계·확정 창 집합·확정 창 불변·커밋 순서 검사, 고정 기대값 fixture 12종, 결함 변형 7종 |
| V3-M2 stage task 재시도 | 9.4 stage 쓰기 | stage 기본 키 + ON CONFLICT, 드라이버 계산 범위와 대조 후 불일치 시 커밋 거부 |
| V3-M3 빈 배치·accepted 0건 | 9.4 | 경계·지표 불변, finalize 시 F 유지 |
| V3-M4 ack와 broker 저장 차이 | 9.4 정확성 판정 범위, F-09 | 캡처한 오프셋 구간 기준, manifest ack는 별도 대조(`stored_without_ack`) |
| V3-M5 SCD2 삭제·재등장 | 6.2, 6.6 | 전체 스냅샷, tombstone, 중복 제거, 삭제 상품의 현재 행 규칙, 시점 조인 deleted 매칭 |
| V3-M6 합성 사용자 연결·입력 버전 | 9.1 | 날짜 없는 generator_generation 기반 사용자 ID, batch ID에 입력 fingerprint, 합성 사용자 지표 용도 제한 |
| V3-M7 동시각 재구매·퍼널·관측 종료 | 10.2, 4.4 | 동시각 두 번째 주문 포함, “첫 이벤트 기준 순서형 퍼널”(view 이후 첫 cart), observation_end를 배타적 종료 시각으로 통일 |
| 낮음: 제목·1~4단계 설명·F-13·13.1/14.2·11.3 | 제목, 4.1, F-13, 13.1, 14.2, 11.3 | 제목 v4, Python 레코드 번호 후 단계별 분할 도구, 영향 범위 재실행, 승인된 재배치 예외, BigQuery job 취소·저장 비용 |
| 검산 | 9.4, sim/*_v4.py | fixture 12/12, 무작위 500개 실패 0, 결함 변형 탐지(100·100·100·100·100·93, 종료 후 수용 탐지) — 순수 Python 논리 모델 |

---

## 부록 D. v4 → v5 변경 내역 (Veri 4차 검토 반영)

| 검토 항목 | 반영 위치 | 요약 |
|---|---|---|
| V4-H1 사라진 세션·사용자가 영향 범위에서 빠짐 | 4.4, 9.3 | affected_sessions = 이전 게시본 D 이벤트의 세션 ∪ 새 후보 세션 ∪ 상태 전이 세션, 사용자·상품도 이전 ∪ 새, 결과 행이 없으면 삭제만, 필수 fixture 추가 |
| V4-H2 장바구니 마트의 교차 세션·추적 성숙 의존 | 4.2, 6.5, 9.3, 12.1 | 증분 대상에서 제외, backfill 완료·과거 재처리 후 `rebuild_cart_mart`로 전체 재빌드, 교차 세션 시험 |
| V4-M1 검사기 입력 전체성·payload | 9.4 합격 판정, sim | 외부에서 캡처한 start/end를 인자로 받아 원문·received_records·장부 범위의 정확한 일치 검사, stream_events payload 대조, 검사기 자체 fixture 2종 |
| V4-M2 stage 모델과 문서 불일치 | 9.4, sim | 모델에 행 수·min/max·직전 오프셋 연속성 검사 구현, stage fixture 7종 |
| V4-M3 7일 상한 불일치 | 10.2, 6.5 | 모든 분류에 같은 추적 창 `(기준, 기준+7일]`, 7일 구매율 정의, 7일 초과 같은 세션 구매 플래그 |
| 낮음: 0.3 그림 | 0.3 | Python 단일 리더 → 중간 Parquet → 단계별 날짜 분할 |
| 낮음: WallClockFuture 설명 | 9.4 | 고정 fixture를 변형 구현에 직접 적용하는 검사 추가 |
| 낮음: 탐지 근거 구분 | 9.4 | 검사기 탐지와 실행 계약 위반 탐지를 표로 분리 |

---

## 부록 E. v5 → v6 변경 내역 (Veri 5차 검토 반영)

| 검토 항목 | 반영 위치 | 요약 |
|---|---|---|
| V5-M1 비영 시작 오프셋 오탐 | 9.4, sim | 검사기 커밋 순서 검사의 시작값을 `start_offset`으로, harness가 실제 오프셋으로 범위·종료값 구성, 비영 시작 fixture 4종, 무작위 시험 절반을 비영 시작으로 |
| V5-M2 퍼널 마트 그레인과 교체 계약 충돌 | 4.2, 6.5, 9.3, 12.1 | 퍼널 마트를 일별 집계 마트로 통일(영향 날짜 전체를 합성 뷰에서 재집계, 날짜 단위 교체), B 기여 보존 시험에 퍼널 포함. 같은 점검으로 날짜 그레인이 없는 마트(category_performance, cohort, rfm, time_pattern)도 발견해 cart 마트와 함께 `rebuild_period_marts` 전체 재빌드 그룹으로 묶음(태스크 이름 변경: rebuild_cart_mart → rebuild_period_marts) |
| 낮음: 4.2 주석 | 4.2 | compute_affected 주석을 이전 ∪ 새 ∪ 상태 전이로 |
| 낮음: 게시 트랜잭션 범위 | 9.3 | cart 마트는 daily_batch 트랜잭션에서 제외, 자체 검증·전체 교체 트랜잭션 |
| 낮음: 추적 창 경계 | 10.2 | 완전 관측 조건을 `기준 + 7일 < observation_end`(E도 `<`)로 엄격화 |

---

## 부록 F. v6 → v7 변경 내역 (사용자 요청 반영, Veri 미검토)

| 변경 | 반영 위치 | 요약 |
|---|---|---|
| MinIO → 로컬 파일시스템 | 0.3, 2.3, 5.1, 5.2, 6.3, 8.1, 8.2, 8.3, 9.5 | MinIO 공식 저장소가 보관(archived) 처리되고 README에 유지보수 중단이 명시되어 교체[9]. 공식 Docker 이미지 제공 중단 시점은 기술 블로그 근거만 있어 미확인. 로컬 `lake/` 디렉터리를 모든 컨테이너에 같은 경로로 마운트, 경로는 `LAKE_ROOT` 설정으로만 참조해 클라우드에서 `gs://`로 교체. raw는 읽기 전용 마운트. S3A 커넥터 제거 |
| 증강 → 결함 주입 사본 + 실데이터 재생 | 0.1, 0.2, 1.3, 2.1, 4.1, 4.2, 4.3, 5.x, 6.1, 6.3, 6.6, 7, 7.1, 9.1, 9.2, 9.4, 10.9, 11.3, 12, 13, 14.1, 15 | 원본 규모로 대용량 학습이 충분해 양을 늘리는 증강 제거. 정제 평가는 일부 날짜의 결함 주입 사본(`fault_test`, DW 미적재), 스트리밍은 real 시각 이동 재생(`replay`). 합성 ID·배수·합성 사용자·증강 품질 리포트 삭제, 성능 실험은 처리 기간 단계로 |
| 용어 | 2.1 | 증강(양 확대)과 증분 게시(9.3)를 구분해 명시 |
| 변경하지 않은 부분 | — | 9.3 증분 게시 계약, 9.4 스트리밍 sink 규칙·검산, 10장 분석 흐름 |

---

## 부록 G. v7 → v8 변경 내역 (Veri v7 검토 반영)

| 검토 항목 | 반영 위치 | 요약 |
|---|---|---|
| V7-H1 새 세대가 이전 재생 메시지를 읽음 | 9.4, F-20 | 세대 전용 토픽 `shop.events.replay.{run_generation}`, 생성 후 producer 시작 전 시작 오프셋 캡처, 메시지에 run_generation 포함·불일치 시 중단, 세대 분리 필수 시험, 오래된 토픽 정리 |
| V7-M1 공유 파일시스템 쓰기·게시 계약 | 8.5, 9.3, 9.5, F-19 | 공통 UID/GID·umask, staging → 버전 디렉터리 → 포인터 파일 rename 게시, 포인터 기반 읽기, advisory lock 단일 작성자, 정리 보호, 0단계 시험 |
| V7-M2 LAKE_ROOT만으로 GCS 이전 불가 | 8.2, 8.3, 8.5 | `lake_io` 인터페이스와 Local/Gcs 백엔드, 백엔드별 게시 구현, 로컬 작업 디렉터리 유지 |
| V7-M3 fault_test 쓰기 경계 | 4.2, 6.3, 9.1, 10.9, F-05 | 실행 모드 필수 인자, `fault_test/<batch>/` 밖 쓰기 거부, DW 접속 정보 미제공, 적재기 non-real 거부·origin 덮어쓰기 금지, 음성 시험 |
| V7-M4 raw 읽기 전용 vs 수집기 | 6.3, 8.5 | raw/data 마운트 분리, 수집기만 raw 쓰기, 새 파일명 게시·덮어쓰기 거부 |
| L1 MinIO 근거 | 16, 부록 F | 공식 저장소 근거 추가, 이미지 중단 시점은 미확인 표기 |
| L2 파일 크기와 메모리 | 2.1 | 디스크 크기와 실행 메모리 구분 |
| L3 재생 모드 | 4.3, 5.1, 9.4 | interval/rate 모드 분리, 시각 변환식, 세대 manifest 고정 |
| L4 표현 | 2.1, 9.1, 10.9 | “규모 확대용 복제 없음, 중복 결함만큼 행 증가 가능”, 순서 불변성은 의미 컬럼 다중집합 비교 |

---

## 부록 H. v8 → v9 변경 내역 (1단계 구현 정합, 데브 요청·사용자 승인)

| 계기 | 반영 위치 | 변경 |
|---|---|---|
| 신뢰 출처(Kaggle, 제공자 업로드)의 실제 원본이 `2019-Oct.csv.zip`(단일 멤버 `2019-Oct.csv`)이며, 6.1은 gzip만 명시 | 0.2 그림, 6.1 | gzip 또는 ZIP 압축 CSV 순차 읽기 허용. ZIP 계약: 멤버 정확히 1개·`*.csv`·경로/암호화 없음·스트리밍 CRC 검증 성공, 위반 시 입력 전체 실패·미게시. 원본 재압축 금지. 다운로드 기록에 컨테이너 형식·멤버 이름·크기·CRC |
| ZIP 도입 시 `source_file_id` 기준 모호 | 6.1 | `source_file_id` = raw에 보존한 **압축 컨테이너 바이트 전체**의 SHA-256. ID 직렬화 `sha256(utf8("{source_file_id}:{source_record_no}"))` 소문자 hex 64자 명시 |
| 6.3 계층형 경로(`bronze/real` 등)와 `lake_io`의 평평한 데이터셋 이름(`/` 금지) 불일치 | 6.3, 9.1 | 데이터셋 이름을 평평하게 확정: `bronze_real`, `bronze_stream`, `silver_events`, `quarantine_bronze_split`, `quarantine_silver`, `fault_test__<batch>__<layer>`. 고정 레지스트리·접두 경로 충돌 금지. fault_test 쓰기 경계 판정을 경로 접두에서 데이터셋 이름 접두로 변경 |

**계층형 경로를 지원(A)하지 않고 평평한 이름(B)을 고른 이유**: `lake_io`의 포인터(`_manifests/<dataset>/<partition>.json`), pin(`_readers/<run>/<dataset>/<partition>/<version>/<token>`), 버전 디렉터리, 잠금 키가 모두 데이터셋 이름을 경로 한 칸으로 가정한다. `/`를 허용하면 `bronze`+파티션 `real`과 `bronze/real`+파티션 P가 같은 디렉터리·pin glob을 공유해 정리 보호 판정이 섞일 수 있고, 이를 막으려면 0단계에서 Veri가 통과시킨 저장소 계약을 다시 설계·검증해야 한다. 평평한 이름은 이 계약을 그대로 둔 채 이름 규칙만 추가한다.

Veri v9 검토(2026-11-19): **승인**, 높음·중간 없음. 낮음 3건(6.3 표 분리, raw 형식·9.1 eval 표기, 레지스트리와 fault 이름 관계)과 구현 권고(ZIP64, CRC 전 미게시, 자원 상한)를 같은 v9에 문서 정리로 반영.

---

## 부록 I. v9 → v10 변경 내역 (1단계 데이터셋 레지스트리 구현 정합, 데브 요청)

| 계기 | 반영 위치 | 변경 |
|---|---|---|
| 레지스트리의 "검증된 batch ID" 문법 미정 | 9.1 실행 식별 | `fault_batch_id` 형식을 소문자 SHA-256 hex 64자로 확정, 계산 직렬화(canonical JSON, schema 1, git 커밋, 입력 fingerprint 구성) 확정. 실제 계산 구현은 4단계 |
| 실행 모드를 저장소에서 어떻게 강제할지 미정, replay와의 관계 모호 | 9.1 실행 모드 | `LocalBackend` 필수 쓰기 정책 `real` / `fault_test(batch)` / `maintenance(cleanup 전용)`, 읽기는 레지스트리 이름만. 쓰기 정책은 `data_origin`과 별개이며 replay는 `real` 정책으로 `bronze_stream`에 씀 |
| 오타 | 9.1 | "메모리(또는 메모리)" 정리 |

---

## 부록 J. v10 → v11 변경 내역 (1단계 bronze 분할 구현 정합, 데브 요청)

| 계기 | 반영 위치 | 변경 |
|---|---|---|
| bronze 분할 시각 형식·격리 사유 우선순위 미정 | 6.1a | 원본 형식 `YYYY-MM-DD HH:MM:SS UTC` 정확 일치·달력 검증, 판정 순서(입력 전체 실패 → 열 개수 → 시각 결측 → 시각 파싱 실패), 헤더 불일치는 입력 전체 실패, 공백 다듬기 금지 |
| 격리 파티션·보존 필드 미정 | 6.1a | `quarantine_bronze_split`, 파티션 `source_file_id=<hex64>`, 보존 필드 목록, 재처리는 새 버전 |
| 여러 날짜 파티션 게시가 원자적이지 않음 | 6.1a | 입력 전체 검사 후 게시, run 완료 기록을 마지막에 쓰고 후속 단계는 완료 run만 입력 |
| 다른 원본 파일과 날짜 파티션 충돌 시 유실 위험 | 6.1a | 1단계는 파티션 버전당 단일 source_file_id, 다른 파일 게시본과 충돌 시 미게시 실패·사람 판단. 정식 다중 파일 규칙은 3단계 착수 전 실측 근거로 결정 |
| Veri v10 낮음 2 | 9.1 | fault_test 출력 판정 문장을 정확 일치 규칙으로 정리 |

---

## 부록 K. v11 → v12 변경 내역 (Veri v11 검토 반영)

| 검토 항목 | 반영 위치 | 변경 |
|---|---|---|
| H1 완료 기록만으로는 다중 파티션 가시성·버전 보존이 안 됨 | 6.1a 게시와 활성 run 스냅샷 | 불변 run manifest(정확한 버전·파일·해시), source_file_id별 활성 포인터(원자 교체), 후속 독자는 활성 run의 정확한 버전을 pin 후 활성 포인터 재확인, cleanup이 활성 run 참조 버전 보호 |
| H2 충돌 시 "아무것도 게시하지 않음"을 보장할 잠금 미정 | 6.1a 실행 직렬화 | 공유 advisory lock `bronze_split`으로 최종 소유권 검사~활성화 직렬화, 잠금 순서 고정(`bronze_split` → 파티션), 판정 근거는 다른 파일의 활성 run manifest |
| M1 같은 파일 재처리 후 어느 run을 쓸지 미정 | 6.1a | source_file_id별 활성 run 하나, 전체 완료 후에만 교체, 이전 run은 이력, 0건 날짜 잔존 방지 |
| M2 run 메타데이터 API·정책·원자 기록 미정 | 6.1a | `lake_io` 예약 메타데이터 API 전용, 불변 manifest·원자 교체·fsync, real 분할 실행만 쓰기, maintenance 변경 불가, run_id 재사용 금지 |
| L1 `\d`의 비ASCII 숫자 | 6.1a 판정 순서 4 | `[0-9]`·fullmatch 명시, 음성 시험 추가 |

---

## 부록 L. v12 → v13 변경 내역 (1단계 staging writer 구현 정합, 데브 요청)

| 계기 | 반영 위치 | 변경 |
|---|---|---|
| bronze `event_date` 타입, 격리 원본 목록 열 이름·타입 미정 | 6.1a 출력 물리 스키마 | `bronze_real`: 원본 9열 string(빈 값은 `""`, null 변환 금지), 식별 3열, `event_date` date32(파티션 이름과 일치). `quarantine_bronze_split`: 식별 3열, `raw_fields` list<string>, `field_count` int64(=목록 길이), `reason_code`·`detected_stage`·`run_id`. 열 고정·쓰기 전 스키마 검사 |

---

## 부록 M. v13 → v14 변경 내역 (후보 보호 계약 v2 반영)

| 계기 | 반영 위치 | 변경 |
|---|---|---|
| 게시한 새 후보가 활성화 전 cleanup으로 지워질 수 있음 (데브·알프·Veri 토론, 계약 초안 v1 → v2, Veri v2 통과) | 6.1a 후보 보호 | 모든 대상 파티션 잠금을 첫 게시 전에 사전순으로 획득해 활성화까지 유지, 활성화 직전 실제 보유 재확인, 상실 시 재개 금지 |
| 잠금 진입 중 SQL 오류·해제 실패 연쇄 (Veri) | 6.1a 후보 보호 | 획득 실패 범위 확대, 전부 정리·원래 예외 보존 |
| v1-H2 활성 보호 조회 fail-closed 누락 | 6.1a 정리 보호·후보 보호 | 조회 순서 고정, 조회 오류 시 tombstone·삭제 0건으로 실패 |
| v1-H1 출력 상한 집합·귀속·시점 미정의 | 6.1a 자원 검사 | run 출력 상한(staging+version)과 data 파일시스템 가용 하한 분리, 검사 시점 5곳 |
| v1-M1 재실행 조건 | 6.1a 실패 후보 | 미활성화 확정 + 중단 사유 해소 때만 새 run_id |
| 활성화 결과 3분류 (Veri) | 6.1a 결과 판정 | 확인 / 미활성 확정 / 불명, 불명 시 자동 재게시 금지 |
| Veri v2 낮음 권고 | 6.1a 자원 검사 | 가용 공간 측정 대상을 lake 루트가 아닌 `backend.data` 파일시스템으로 명시 |
| 시험 | 6.1a 후보 보호 필수 시험 | 시험 1~10과 차단 기준 |
| Veri v14 초안 M1 | 6.1a 실행 직렬화 | v12의 "실패하면 이전 활성 run 유지"를 교체 시도 전 중단으로 한정, 이후는 결과 판정 3분류 |
| Veri v14 초안 M2 | 6.1a 자원 검사 | 측정 직렬화(단일 writer·배치 경계, 게시 중 오케스트레이터 직렬화, 같은 run 동시 쓰기·이동 금지) 복원 |
| Veri v14 초안 L1 | 6.1a 획득·해제 실패 | 함께 발생한 정리 오류 별도 기록 |

---

## 부록 N. v14 → v15 변경 내역 (분할 실행 관리 계약, 데브 구현 질문)

| 계기 | 반영 위치 | 변경 |
|---|---|---|
| run manifest 저장 API 구현 중 "기록 전 실패한 run_id 재사용 방지"의 책임 미정(데브, 2026-11-19 알프 판단: 오케스트레이터 책임, 후속 계약 필요) | 6.1a 분할 실행 관리 | 첫 staging 쓰기 전 run 예약 파일 배타 생성, 예약·manifest 존재 시 재사용 거부, 생성 방식만으로 통과 금지 |
| 이전·실패 run 활성화 금지, `real` 정책만으로 실행 자격 미입증(데브, 같은 날 알프 판단) | 6.1a 분할 실행 관리 | 같은 실행의 claim_token 확인, 활성화 진입 조건 ①~⑦, 하나라도 거짓이면 미활성화 확정 |
| 설치 후 fsync 오류 시 기록 여부 불확실(Veri run_metadata 1차 검토 관측) | 6.1a 기록 예외의 해석 | 쓰기 예외만으로 미기록 단정 금지, 재조회로 판정 |
| 측정 API 중복(`run_budget` vs 미추적 `run_output_stats`, 데브 2026-11-20) | 6.1a 측정 API 정식 의존성 | `lake_io.run_budget` 단일 정식 의존성 |
| 시험 | 6.1a 분할 실행 관리 필수 시험 | 시험 11~18, 차단 기준에 run_id 재사용·자격 없는 활성화 추가 |
| Veri v15 초안 M1 (토큰 일치만으로 같은 프로세스의 실패 실행 배제 불가) | 6.1a 실행 자격·종료 상태, 시험 14a | 되돌릴 수 없는 `aborted` 상태와 활성화 권한 영구 폐기, 예약 파일에서 토큰 복원 금지, 토큰은 보안 인증 아님 |
| Veri v15 초안 M2 (강제 종료 후 "이전 run 유지"가 교체 후 종료와 충돌) | 6.1a 시험 14 | 첫 교체 시도 전 종료로 한정, 이후는 재조회·3분류, 재개·재활성화·자동 롤백 금지 |
| Veri v15 초안 L1 (⑦ 기준 시점 모호) | 6.1a 진입 조건 ⑦, 시험 16 | 예약 직후·첫 입력 읽기 전 고정한 낙관적 기준값, 변경 시 거부, 기준값 갱신 금지, 잠금·fencing 대체 아님 |

## 부록 O. v15 → v16 변경 내역 (클라우드 직전 3일 경로 실행 범위 개정, 사용자 직접 승인)
| 계기 | 위치 | 변경 | 이유 |
|---|---|---|---|
| 사용자 직접 지시(탐정 전달, 2026-11-23): 3일 내 Google Cloud 직전까지, 시간이 드는 비필수 항목은 구현·시험 제외 | 머리말, 13.3(신설) | 제외 X1~X10, 유지 조건, v15 대비 필수 요소 차이, 로컬 자원·운영 범위 | 로컬 MVP 완료까지의 시간 단축. 정확성·보안·게시 보호는 유지 |
| 같은 지시 | 13.3 | 13.3과 다른 장(5.4, 9.1, 9.2, 9.3, 9.4, 10.6, 12.1, 13.2)이 충돌하면 13.3이 우선 | 기획서 전체를 다시 쓰지 않고 최소로 개정 |
| 운영 변경(2026-11-23) | 머리말 | v16은 Veri 검토 없이 알프가 확정 | Veri 프로젝트 제외 |
| 사용자 승인 자원 정책(탐정 정본 `resource-policy-development-first.md`, 2026-11-23) | 13.3 자원·운영 범위 | 70% 규칙과 C1 예산식을 대체: S = max(4 GiB, T/4), 예비분 PG·기타 각 1 GiB 기본, 새 상한 = min(8 GiB, A − S − 예비분), 설치 1 GiB, 부하 중 3 GiB 미만이면 다음 작업 중지, 중복 유휴 UI 정리 허용 | 과도한 제약 완화. swap 0·강제 상한·정확성·보안·게시 보호는 유지 |

## 부록 P. v16 → v16.1 변경 내역 (진행 현황 반영과 자원 정책, 사용자 요청)
| 근거 | 위치 | 변경 | 이유 |
|---|---|---|---|
| 사용자 요청 "현재 진행 상황을 기획서에 반영" (2026-11-25) | 첫머리 문서 상태, 13.4(신설) | 단계별 현황, 실데이터 게시 날짜와 행 수, 10-04 HOLD 이력, v16 이후 확정된 세부 계약 목록 | 오래된 상태 문구를 바로잡고 현재 기준을 한곳에 둔다. 기록용이며 판정이나 허가가 아니다 |
| 위 부록 O 마지막 행(자원 정책) | 13.3 자원·운영 범위 | 메모리 예산 개정 | 부록 O 참조 |
| — | `docs/history/plan-v16.md`, `docs/stage5/` | v16 원문 보존, 5단계 세부 계약 원문 추가 | 덮어쓰기 금지 원칙, 근거 추적 |
| 사용자 결정 "권장대로 해" (2026-11-25), 총괄 영향 보고 `operations-transition-impact.md` | 13.5(신설), 13.3 유지 목록, 13.4 | 실무형 운영 전환 6개 항목, 008·009 게시 대조 표현 정정, 10-04 새 작업 재처리 | 실행 승인과 계약 방식이 실무보다 무거워서. 소급 적용하지 않음 |
