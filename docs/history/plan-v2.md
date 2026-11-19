# 통합 기획서 v2 — 이커머스 행동 로그 데이터 플랫폼 구축 및 분석 프로젝트

> 학습·포트폴리오용 단일 상세 기획서 (v1 검토 의견 반영본)
> 문서 상태: 착수 검토용 기획 초안. 아직 설치·다운로드·구현·측정·분석을 하지 않았다.
> 이 문서의 규모·성능·비용·일정 수치는 모두 제안값이며, 실제 측정 후 확정한다.
> 분석 장(10장)의 질문·지표·가설은 **분석 계획**이며 결과가 아니다.
> v1 파일(`plan-integrated-ecommerce-data-platform.md`)은 보존하며, 변경 내역은 부록 A에 있다.

---

## 0. 한눈에 보기

### 0.1 한 줄 정의
공개 이커머스 행동 로그를 수집하고, Spark로 규모를 늘리고 정제하며, Kafka로 실시간 이벤트를 흘려보내고, Airflow로 날짜 단위 배치를 돌려 데이터 웨어하우스에 스타 스키마 데이터마트를 만든 뒤, 그 마트로 **질문 정의 → 지표 정의 → 품질 확인 → 탐색 → 핵심 분석 → 검증 → 인사이트 → 보고**까지 수행한다. 로컬 MVP(분석 포함)를 먼저 완성한 뒤, 같은 플랫폼을 Google Cloud에 Docker와 Terraform으로 배포하는 것을 독립 확장 단계로 둔다.

### 0.2 학습 목표와 프로젝트 단계 대응

| 학습 목표 | 이 프로젝트에서 하는 일 | 단계 (13장) |
|---|---|---|
| SQL + Python | 수집 스크립트, 프로파일링, 품질 검사, 분석 쿼리 | 1, 6 |
| 데이터 모델링·DW 개념 | 레이어 설계, 스타 스키마, 그레인, 대리 키, SCD Type 2(연습용 상품 마스터), dbt 모델·테스트, 검증 후 게시 패턴 | 2 |
| Airflow 배치 파이프라인 | 날짜 단위 DAG, 재시도, backfill, 품질 게이트, 멱등성, 동시성 제어 | 3 |
| Spark 대용량 처리 | 날짜 분할, 증강, 결함 주입, 정제, 파티셔닝, 성능 측정 | 4 |
| Kafka 스트리밍 | 재생기 → Kafka → Structured Streaming → 멱등 sink, 장애 주입 복구 실험 | 5 |
| 데이터 분석 | 지표 정의서, EDA, 퍼널·장바구니·카테고리·코호트·RFM·시간 분석, 검증, 인사이트 보고서, 대시보드 | 6 (10장) |
| 클라우드 + Docker/Terraform | bootstrap/실험 자원 분리, GCS·BigQuery·서버리스 Spark 배치·VM(스트리밍 포함), 이미지 배포, 비용 제한 장치 | 7 (확장) |

### 0.3 전체 아키텍처

```
                 ┌──────────────────────────── 로컬 (Docker Compose) ────────────────────────────┐
[REES46 공개 로그] │                                                                              │
 월별 CSV/.gz ──▶ [수집: Python] ─▶ raw (MinIO, 원본 보존, 다운로드 기록)                          │
                 │                       ▼                                                      │
                 │      [Spark] 월 파일 → 날짜별 bronze_real (Parquet, source_event_id 부여)        │
                 │                       ├─▶ [Spark 증강] bronze_synth_clean → bronze_synth_faulty │
                 │                       ▼                                                      │
                 │      [Spark 정제·세션 귀속] silver_events (data_origin, quality_flags)           │
                 │                       │                                                      │
                 │  [재생기] ─▶ Kafka ─▶ [Structured Streaming] ─foreachBatch 멱등 upsert─▶          │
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
                 │   · VM(Docker: Airflow, Kafka, 재생기, Spark Streaming, Metabase)               │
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
- 데이터 규모를 단계적으로 키우면 로컬 Spark에서 어느 지점부터 메모리·셔플·디스크가 병목이 된다.
- 결함을 일부러 주입하고 정답 목록(manifest)을 남기면 정제 로직의 정밀도·재현율을 측정할 수 있다.
- 스트리밍에서 중복 전달·늦은 도착을 sink 설계(멱등 키)와 명시적 격리 규칙으로 통제할 수 있다.
- 클라우드 이전 시 처리 시간과 비용의 균형을 측정으로 설명할 수 있다.

---

## 2. 현실적인 한계

### 2.1 증강(데이터 확대)의 의미
- 합성 데이터는 원본 패턴을 재조합한 것이며 **새로운 고객 행동이나 인사이트를 만들지 않는다.**
- **모든 비즈니스 분석은 원본(real) 데이터로만** 한다. 증강 데이터는 성능 실험, 정제 로직 검증, 스트리밍 부하 실험, 증강 품질 평가에만 쓴다.
- 모든 테이블에 `data_origin`(real / synthetic)을 두고, 분석용 마트는 real만 담는다.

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
3. **날짜 분할 적재**: Spark가 월 파일을 한 번 읽어 `event_date`(UTC) 파티션의 bronze_real로 저장하고, 각 행에 `source_event_id`를 부여한다(6.1).
4. **증강**: 날짜 파티션 단위로 합성 데이터를 만든다. 결함 주입 전(`bronze_synth_clean`)과 후(`bronze_synth_faulty`)를 분리 저장한다.
5. **정제·세션 귀속**: real과 synthetic_faulty에 같은 규칙을 적용해 silver_events를 만든다. 세션은 **세션 시작 시각의 UTC 날짜**에 귀속한다(4.4).
6. **스트리밍(병행)**: 재생기가 합성 이벤트를 Kafka로 보내고, Structured Streaming이 멱등 upsert로 결과 테이블에 쓴다.
7. **데이터마트**: run별 스테이징에 적재 → dbt 변환·테스트 → 통과 시 게시(4.2).
8. **분석·인사이트**: real 마트로 분석 질문에 답하고 보고서·대시보드 작성.
9. **운영**: Airflow가 3~7을 날짜 단위로 실행한다.
10. **배포(확장)**: 로컬 MVP 완료 후 Google Cloud로 이전.

### 4.2 날짜 단위 배치 시나리오
과거 데이터이므로 Airflow 논리 날짜(2019-10-01, 10-02, …)를 하루씩 진행시키는 시뮬레이션으로 운영한다.
```
check_bronze_partition(D) → spark_augment(D) → spark_clean_silver(D, 경계 재처리 포함)
 → quality_gate_silver(D) → load_dw_staging(run_id, D)
 → dbt_build(run_id: staging→차원·팩트→마트, 임시 스키마) → dbt_test(run_id)
 → quality_gate_marts(run_id) → publish(run_id)  ← 통과 시에만 게시 스키마로 교체
 → refresh_analysis_snapshots → notify
```
- 월 파일 → 날짜 분할(3단계)은 월마다 한 번 실행하는 별도 DAG(`monthly_split`)로 둔다.
- 게시(publish)는 PostgreSQL에서는 트랜잭션 안의 스키마/뷰 교체, BigQuery에서는 검증된 테이블로의 교체 방식으로 한다(구체 방법은 2·7단계에서 확정).
- 게이트 실패 시 게시하지 않으므로 직전 성공 마트가 그대로 유지된다.

### 4.3 실시간 시나리오
재생기가 bronze_real의 특정 날짜 세션을 바탕으로 합성 이벤트를 만들어 “지금 발생하는 것처럼” Kafka에 보낸다. Structured Streaming은 1분 창 이벤트 수, 장바구니·구매 수, 인기 카테고리를 계산한다. 이 지표는 **운영 모니터링 연습용(synthetic)** 임을 화면에 표시한다.

### 4.4 날짜 경계와 누적 속성 규칙
- 모든 날짜는 **UTC** 기준이다.
- 세션 귀속일 = 세션 첫 이벤트의 UTC 날짜. 날짜 D 처리 시 D 파티션과 **D+1 파티션 앞부분 중 D에 시작한 세션의 이벤트**를 함께 읽는다. 경계 허용 범위(예: D+1의 처음 N시간)는 1단계 프로파일링에서 세션 길이 분포를 보고 정한다. 범위를 넘는 세션은 플래그로 남긴다.
- D+1 데이터가 아직 처리 대상이 아니면 D의 세션 지표는 ‘잠정’으로 표시하고, D+1 처리 때 D를 재계산한다.
- `user_session`이 사용자 간에도 고유한지 1단계에서 확인한다. 고유하지 않으면 세션 키를 `(user_id, user_session)` 복합 키로 쓴다.
- 사용자 첫 관측일·첫 구매일은 **당일 데이터가 아닌 누적 이력**(이전 게시본 + 당일)으로 갱신한다. 과거 날짜를 다시 처리하면 그 날짜 이후의 누적 속성을 재계산한다.

---

## 5. 화면 및 상호작용

명령·화면 이름은 제안이다.

### 5.1 명령줄
| 명령 (제안) | 동작 |
|---|---|
| `make up PROFILE=storage\|batch\|stream\|orchestration\|bi` / `make down` / `make status` | 단계별 서비스 실행·종료·자원 상태 |
| `python -m ingest --month 2019-10` | 수집·기록 |
| `spark-submit jobs/split_month.py --month 2019-10` | 월 파일 → 날짜별 bronze, source_event_id 부여 |
| `spark-submit jobs/augment.py --date ... --scale 3 --seed 42 --faults default` | 증강(clean/faulty 분리) |
| `spark-submit jobs/clean_silver.py --date ...` | 정제·세션 귀속 |
| `python -m replay --date 2019-10-05 --rate 2000/s --duration 20m --faults late:2%,dup:1%` | 스트리밍 재생 (수치는 예시) |
| `python -m chaos --point after_sink_commit` | 지정 지점 장애 주입(9.4) |
| `dbt build --target local` / `--target gcp` | 마트 빌드·테스트 |
| `make bench SCALES=1,3,10` | 규모별 성능 측정 |
| `terraform -chdir=infra/bootstrap apply` / `infra/envs/dev plan·apply·destroy` | 클라우드 자원 관리 |

### 5.2 운영 화면
| 화면 | 확인 내용 |
|---|---|
| Airflow UI | DAG 실행 이력, 실패 태스크, backfill 진행, 게시 여부 |
| Spark UI | 단계별 시간, 셔플 크기, 파티션 수, 스트리밍 마이크로배치 지연 |
| Kafka (CLI 또는 경량 UI) | 토픽 메시지 수, 소비 지연 |
| MinIO / GCS 콘솔 | 계층별 용량, 파일 수 |
| dbt docs | 모델 계보, 컬럼 정의, 테스트 |

### 5.3 리포트
- **품질 리포트**: 계층별 행 수 변화, 사유별 격리·플래그 건수, 결측률, 결함 유형별 정밀도·재현율.
- **증강 품질 리포트**: real vs synth_clean 분포 비교(10.9).
- **성능 리포트**: 측정 조건을 포함한 규모별 처리 시간·메모리·디스크(9.2).
- **스트리밍 리포트**: 전송 건 분류표(9.4), 장애 주입 지점별 복구 결과.
- **분석 보고서**: 10장 흐름에 따른 결과와 인사이트 카드.

### 5.4 대시보드 (Metabase 제안)
| 페이지 | 대상 | 데이터 범위 |
|---|---|---|
| 1. 비즈니스 개요 | 운영팀 | real |
| 2. 퍼널·장바구니 이탈 | 운영팀 | real |
| 3. 카테고리·브랜드·가격대 | 상품 담당 | real |
| 4. 고객 재구매·코호트·RFM | 운영팀 | real |
| 5. 실시간 모니터링 | 엔지니어 | synthetic (명시) |
| 6. 데이터 품질·파이프라인 상태 | 엔지니어 | 운영 메타데이터 |
| 7. 성능·비용 | 엔지니어 | 측정 결과 |

비즈니스 페이지(1~4)는 real 마트만 연결한다.

---

## 6. 데이터 모델링과 DW 설계

### 6.1 이벤트 식별자 (H1 반영)
- `source_event_id` = `hash(원본 파일 식별자, 원본 파일 내 행 번호)`. 원본 파일 식별자는 다운로드 기록의 파일명과 자체 계산 해시로 정한다. 같은 파일을 다시 수집해도 같은 값이 나온다.
- 합성 이벤트 ID: `synthetic_event_id` = `hash(synthetic_batch_id, source_event_id, replica_index)`. 별개 합성 이벤트는 서로 다른 ID를 가진다.
- 주입된 **의도적 중복(재전송)** 은 같은 ID를 유지한다. 따라서 ID 기준 중복 제거는 주입 중복만 제거하고, 내용이 같은 별개 이벤트는 보존한다.
- 내용이 완전히 같은 원본 행은 삭제하지 않고 `quality_flags`에 `content_duplicate_suspect`를 남긴다. 분석에서 이 행의 포함·제외에 따른 민감도를 확인한다(10.6).

### 6.2 상품 차원과 SCD2 (H2 반영)
REES46에는 상품 마스터 변경 이력이 없으므로 두 가지를 분리한다.

| 테이블 | 성격 | 용도 |
|---|---|---|
| `dim_product_observed` | **이벤트에서 관측된 상품 속성 이력**: product_id별로 (brand, category_id) 조합이 관측된 첫·마지막 시각. 가격은 차원 속성으로 쓰지 않고 팩트의 `price_at_event`로 둔다. | real 분석용. “상품 정보가 이 기간에 이렇게 관측되었다”는 의미이며, 업무상 유효 기간이 아님을 문서화 |
| `dim_product_scd2` | **연습용 합성 상품 마스터 변경 fixture**로 만든 SCD Type 2 차원(product_sk, product_id, brand, category_id, list_price, valid_from, valid_to, is_current) | DW 개념(SCD2, 시점 조인) 학습용. real 분석 마트에 연결하지 않음 |

- 1단계 프로파일링: product_id별 brand·category_id 변동 수, 같은 시각 상충 값, 결측 ↔ 값 전환을 측정한다. 의미 있는 변동이 있으면 `dim_product_observed`에 관측 구간 규칙을 정의하고, 없으면 그 사실을 기록한다.
- 연습용 fixture: 소수 상품에 대해 가격·브랜드·카테고리 변경 시나리오를 날짜별 스냅샷 파일로 만든다(같은 시각 충돌, 늦게 들어온 변경, 과거 재실행 포함). dbt snapshot은 **스냅샷 파일의 기준 시각 컬럼**(`updated_at`)을 쓰는 timestamp 방식으로 하고, 실행 시각 기반 check 방식을 과거 이벤트 시점 조인에 쓰지 않는다. [3]
- 구간 규칙: `[valid_from, valid_to)` 반열린 구간, 현재 버전의 valid_to는 NULL(또는 최대값), 같은 시각 변경 충돌은 fixture 생성 규칙에서 금지하고 테스트로 검출.
- 시점 조인 연습: 연습용 합성 주문 이벤트(fixture)와 `dim_product_scd2`를 이벤트 시각으로 조인한다.

### 6.3 레이어
| 레이어 | 위치 (로컬 / 클라우드) | 형식 | 원칙 |
|---|---|---|---|
| raw | MinIO / GCS `raw/` | 원본 CSV·gz | 수정 금지 |
| bronze | `bronze/real/event_date=…`, `bronze/synth_clean/batch=…`, `bronze/synth_faulty/batch=…`, `bronze/stream` | Parquet | 값은 그대로, ID 부여 |
| silver | `silver/events/event_date=…` | Parquet | 정제·표준화, `data_origin`, `quality_flags`, 세션 키 |
| quarantine | `quarantine/` | Parquet | 규칙 위반 행과 사유 |
| DW staging | PostgreSQL / BigQuery `stg_run_{run_id}` | 테이블 | run별 임시 |
| DW core·marts | `core`, `marts` (게시본) | 스타 스키마·마트 | 검증 통과본만 |
| ops | `ops` | 메타데이터 | 실행·품질·비용·manifest |

### 6.4 스타 스키마 (real)
```
                dim_date ─┐
                dim_time ─┤
 dim_category ─ dim_product_observed ─┤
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
| `fct_events` | source_event_id | event_ts_utc, date_key, time_key, user_id, session_key, product_id, category_id, event_type, price_at_event, quality_flags |
| `fct_sessions` | session_key | 귀속일, 시작·종료, 이벤트 수, view/cart/purchase 이벤트 수, 단계 도달 여부, 경계 플래그 |
| `fct_orders` | session_key (구매 있음) | 주문 시각 = 세션 내 첫 purchase 시각, `purchase_event_count`, `purchase_price_sum`, 사용자 첫 주문 여부(동률 시 session_key 사전순) |
| `fct_order_items` | session_key × product_id | `purchase_event_count`, `purchase_price_sum`, `distinct_price_count`, `min_price`, `max_price` (M7 반영: 수량으로 해석하지 않음) |

금액은 소수점 오차를 피하기 위해 고정소수점(예: NUMERIC/DECIMAL)으로 저장하고, 통화 단위는 데이터 설명에 없으므로 ‘단위 미상’으로 표기한다.

### 6.5 분석 마트 (real 전용)
| 마트 | 그레인·내용 |
|---|---|
| `mart_daily_kpi` | 날짜: 활성 사용자, 세션, 단계별 도달 세션, 주문, 근사 구매액 |
| `mart_funnel_reach` | 날짜 × 카테고리: 세션×카테고리 그레인의 단계 **도달** 수(비순서) |
| `mart_funnel_ordered` | 날짜 × 카테고리: 같은 상품 기준 view→cart→purchase **순서 통과** 수 |
| `mart_cart_abandonment` | 장바구니 세션 × 상품: 같은 세션 구매 여부, 후속 구매 여부(10.2) |
| `mart_category_performance` | 카테고리·브랜드·가격대: 조회 세션, 구매 세션, 구매율, 최소 표본 충족 여부 |
| `mart_cohort_retention` | 첫 구매 월 × 경과 월: 달력 월 리텐션, 고정 추적 누적 재구매(10.2) |
| `mart_rfm` | 사용자: 기준일, R/F/M, 점수, 세그먼트, 규칙 버전 |
| `mart_time_pattern` | 요일 × 시간대(UTC): 세션, 구매율 |

### 6.6 dbt 테스트
- 그레인 키 고유성·not null, 허용값(event_type, data_origin), 팩트 → 차원 관계.
- 마트에 synthetic 행 0건.
- `mart_funnel_ordered`: 뒤 단계 수 > 앞 단계 수이면 **오류**. `mart_funnel_reach`: 역전 가능하므로 경고 대신 비율을 리포트(L 반영).
- `dim_product_scd2`: product_id별 구간 비중첩, 현재 버전 정확히 1개, **연습용 팩트 각 행이 정확히 1개 버전에 매칭**.
- 세션 귀속: 세션 키가 두 귀속일에 동시에 존재하지 않음.

---

## 7. 기능 명세와 수용 조건

| ID | 기능 | 처리 규칙 | 수용 조건 |
|---|---|---|---|
| F-01 | 수집 | 임시 파일 → 완료 후 이동, 크기·자체 해시 기록 | 재실행 시 중복 저장 없음, 부분 파일 미적재 |
| F-02 | 원본 보존 | raw 읽기 전용 | 수집 후 raw 해시 변경 0건(변경 감지 목적) |
| F-03 | 날짜 분할 적재 | 스키마 명시, source_event_id 부여 | 원본 행 수 = bronze 행 수 + 격리 행 수, source_event_id 고유, 같은 파일 재처리 시 ID 동일 |
| F-04 | 증강 | 9.1 규칙, clean/faulty 분리 | 같은 코드 버전·seed·입력에서 **정렬된 행 집합(키+값)의 해시**가 동일(파일 바이트 체크섬은 기준으로 쓰지 않음) |
| F-05 | 합성 ID | 6.1 규칙 | 합성 user_id·세션·이벤트 ID와 원본 ID 교집합 0건 |
| F-06 | 결함 주입 | 9.1, 한 행에 결함 1종 원칙 | manifest에 (원본 ID, 결함 후 ID, 결함 유형, 변형 내용, 기대 처리 결과) 기록 |
| F-07 | 정제 | 7.1 규칙, real/synthetic 동일 | 사유별 건수 기록, 결함 유형별 정밀도·재현율과 정상 행 오격리율 산출 |
| F-08 | 스트리밍 sink | foreachBatch + 멱등 upsert(9.4) | 9.4 장애 모델의 각 주입 지점에서, 정책상 수용 대상 이벤트의 결과 ID 집합 = 기대 ID 집합(중복·누락 0), 창 집계값 일치 |
| F-09 | 늦은 이벤트 | 명시적 지연 판정 후 격리(9.4) | 모든 전송 건이 수용·중복·깨진 메시지·지연 제외 중 하나로 분류되고 합계 일치 |
| F-10 | 실시간 지표 | 1분 창, 수용 이벤트 기준 | `stream_events` 수용분으로 재계산한 창 집계와 일치, late 판정 기록이 9.4 규칙을 만족 |
| F-11 | DW 적재 | run별 스테이징 | 같은 날짜 재실행 시 게시본 중복 없음 |
| F-12 | 차원·팩트 | dbt, 6.6 테스트 | 6.6 테스트 전부 통과 |
| F-13 | Airflow DAG | 4.2, max_active_runs=1 | 실패 날짜만 재실행 가능, 게이트 실패 시 게시 안 됨, 직전 게시본 유지 확인 |
| F-14 | 분석 재현성 | 저장된 SQL/노트북 | 재실행 결과 일치 |
| F-15 | 성능 측정 | 9.2 조건 기록 | 조건 기록 포함, 각 조건 최소 3회 측정(제안), 결과는 학습 기록이며 일반적 성능 우위 주장에 쓰지 않음 |
| F-16 | 클라우드 배포 | bootstrap / 실험 스택 분리 | 실험 스택 `apply` → 1일치 성공 → `destroy` 후 **실험 스택 자원 목록**의 잔여 0, bootstrap 잔존 목록과 일치 |
| F-17 | 비밀값 관리 | 저장소에 비밀값 없음 | 비밀값 검사 도구 통과 |
| F-18 | 버전 고정 | 0단계 호환표·lock | smoke test 4종(9.5) 통과 |

### 7.1 정제 규칙
| 대상 | 규칙 | 처리 |
|---|---|---|
| ID 중복 | 같은 source_event_id 또는 synthetic_event_id | 1건 유지(주입 재전송 제거) |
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
| 오브젝트 스토리지 | MinIO | raw·bronze·silver (S3 호환) |
| 대용량 처리 | Apache Spark (PySpark 배치 + Structured Streaming) | 분할·증강·정제·스트리밍 |
| 메시지 큐 | Apache Kafka (단일 브로커) | 실시간 이벤트 |
| DW | PostgreSQL | 로컬 스타 스키마 |
| 변환·테스트 | dbt (postgres / bigquery 어댑터) | DW 모델링 |
| 오케스트레이션 | Apache Airflow | 날짜 단위 배치 |
| 분석 | Jupyter, pandas(집계 결과만), SQL | EDA·분석 |
| 대시보드 | Metabase | 시각화 |

### 8.2 버전 호환표 (M2 반영, 0단계 필수 산출물)
아래 항목의 버전을 정하고 lock 파일과 이미지 태그로 고정한다. **현재 버전 미정이므로 특정 조합의 호환을 주장하지 않는다.**
- Python, Java, Spark, Spark의 Scala 바이너리 버전
- Spark–Kafka 커넥터, Hadoop/S3A(MinIO), GCS·BigQuery 커넥터
- Kafka, PostgreSQL JDBC 드라이버
- Airflow와 Google provider
- dbt-core, dbt-postgres, dbt-bigquery
- Terraform, Google provider
컨테이너별 의존성을 분리한다(Spark 이미지와 Airflow 이미지에 같은 라이브러리를 섞지 않음).

### 8.3 클라우드 (Google Cloud)
| 로컬 구성 | 클라우드 대응 (제안) |
|---|---|
| MinIO | Cloud Storage 버킷 (raw, lake, checkpoint) |
| 로컬 Spark 배치 | 서버리스 Spark **배치** 워크로드 (Airflow `DataprocCreateBatchOperator`로 제출) [5][6] |
| 로컬 Structured Streaming | **VM의 Spark Streaming 컨테이너**(Spark local 모드, H8 반영). sink는 로컬과 같은 멱등 로직을 재사용하도록 **VM의 PostgreSQL 컨테이너(serving)** 로 정한다. 체크포인트는 GCS 버킷(GCS 커넥터는 8.2 호환표에 포함). 컨테이너는 자동 재시작하고 같은 체크포인트 경로를 쓴다. serving 결과는 Airflow가 주기적으로 GCS Parquet로 내보내 BigQuery에 배치 적재한다 |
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
    compute/           # VM, 방화벽, 영구 디스크(Kafka·Airflow 메타DB), 시작 스크립트
    registry/          # Artifact Registry
    secrets/           # Secret Manager 비밀
    budget/            # 예산 알림
```
- **삭제 대상 목록**(실험 스택 전 자원)과 **잔존 허용 목록**(bootstrap 버킷·API·배포 계정, 결제 계정 연결)을 문서로 관리한다.
- 이미지 build/push는 Terraform 밖의 스크립트(또는 CI)로 수행한다.

---

## 9. 각 기술의 상세 설계

### 9.1 Spark 증강 (M3·M4 반영)
- **배수 정의:** `scale = k`이면 합성 **세션 수**가 해당 날짜 real 세션 수의 (k−1)배다. 이벤트 수는 세션 길이 차이로 정확히 (k−1)배가 되지 않으며 실제 비율을 리포트한다. real은 포함하지 않는다(총량 = real + synthetic).
- **추출:** `hash(seed, date, replica_index, source_session_key)` 기반 결정적 추출(분산 처리 순서와 무관).
- **사용자 구성:** 원본 사용자 단위로 묶어 복제할지(재구매 패턴 보존) 세션 단위로 할지 착수 전 결정(15장).
- **시간 이동:** 세션 단위 이동, 세션 내부 간격 유지. **이동 후 세션 시작 시각이 같은 UTC 날짜 안에 있도록 제한**하며, 세션 끝이 다음 날로 넘어가는 경우는 4.4 경계 규칙을 똑같이 적용한다. 시간대 분포 변화는 증강 품질 리포트에서 측정한다.
- **clean / faulty 분리:** 결함 주입 전 `bronze_synth_clean`, 주입 후 `bronze_synth_faulty`. 분포 비교는 clean으로, 정제 평가는 faulty로 한다.
- **결함 주입:** 한 행에는 결함 1종만 넣는다(가림 방지). 유형: ID 재전송(중복), 필수값 결측, 시각 형식 손상, 음수 가격, **저장 순서 섞기**(값은 그대로, 파일 내 순서만 변경) — 시각 값 손상과 구분한다.
- **정답 고정:** 작은 고정 fixture(수천 행 수준, 제안)로 결함별 기대 처리 결과를 먼저 확정한 뒤 대규모 실행을 한다.

### 9.2 Spark 성능 실험
- 비교: CSV 직접 vs Parquet, 파티션·셔플 설정, 배수 1×/3×/10×(상한은 측정 후), 작은 파일 병합 효과, 로컬 vs 서버리스 Spark.
- **기록 조건(L 반영):** 코드·이미지 버전, 입력 크기, 자원 설정, 콜드/웜 캐시 여부, 실행 순서, 실패 여부, 반복 횟수와 분산(최소·중앙값·최대).

### 9.3 Airflow 설계 (H6 반영)
- DAG `monthly_split`, `daily_batch`(4.2), `weekly_maintenance`(파일 병합, 오래된 증강 배치·스테이징 삭제, 품질 리포트).
- 원칙: 날짜 파티션 덮어쓰기 + run별 스테이징 + 검증 후 게시. 초기에는 `max_active_runs=1`로 backfill도 날짜 순서대로 실행하고, 공유 차원(`dim_user`, `dim_product_observed`) 갱신은 직렬화한다. 병렬화는 공유 차원 갱신을 분리한 뒤 검토한다.
- 과거 날짜 재실행 시 4.4의 누적 속성 재계산 범위를 함께 재실행한다.
- 품질 게이트: 필수값 결측률, 행 수 급변, 세션 귀속 중복, dbt 테스트.

### 9.4 Kafka 스트리밍 설계 (H3·H4 반영)
- **토픽·키:** `shop.events.synthetic`, 키 = 세션 키(세션 내 순서 보장 목적). 파티션 수는 처리량 실험으로 결정.
- **메시지:** `synthetic_event_id`, 이벤트 필드, `sent_at`, 재생 배치 ID. 의도적 재전송은 같은 ID.
- **재생기 manifest:** 전송한 모든 메시지의 ID, 결함 유형(정상/재전송/깨짐/지연), 지연 시간.
- **sink 설계:** Spark `foreachBatch`는 장애 시 같은 배치를 다시 쓸 수 있는 at-least-once 동작을 전제로 한다. [7] 따라서 sink(PostgreSQL)에서 멱등성을 직접 보장한다. `foreachBatch(df, batch_id)` 안에서 **하나의 DB 트랜잭션**으로 다음을 수행한다.
  1. 배치 장부 `stream_batches(query_name, batch_id)`에 삽입한다. 이미 있으면 이전에 커밋된 배치이므로 아무것도 쓰지 않고 종료한다. `query_name`은 쿼리별 고정 이름으로 두어 서로 다른 쿼리의 batch_id 충돌을 막는다.
  2. 깨진 메시지 → `stream_quarantine`(사유: malformed).
  3. 미래 시각(수신 시각 + 허용 오차 초과, 제안 5분) → `stream_quarantine`(사유: future).
  4. 늦은 이벤트 판정(아래) → `stream_quarantine`(사유: late, 판정 당시 `finalized_until` 값 저장).
  5. 나머지 → `stream_events`에 `INSERT … ON CONFLICT (synthetic_event_id) DO NOTHING`. 충돌 건은 `stream_duplicates`에 기록.
  6. `stream_progress`의 `max_event_time`과 `finalized_until`을 갱신한다.
  7. 이번 배치가 영향을 준 **미확정 창**만 `stream_events`에서 다시 집계해 `stream_metrics`에 (창 시작, 지표명) 키로 upsert한다.
  8. 커밋한다.
- **정확성 테스트는 Kafka 파티션 1개**로 수행해 도착 순서를 결정적으로 만든다. 처리량 실험만 파티션 여러 개를 쓴다.
- **늦은 이벤트(명시적 격리):** Spark 워터마크는 임계보다 늦은 데이터를 자동으로 격리하지 않으며 처리될 수도 버려질 수도 있다. [7] 그래서 운영 지표 경로는 Spark 상태 집계 대신 위 sink의 명시적 규칙을 쓴다.
  - 창: 이벤트 시각 기준 1분 텀블링 창.
  - 확정 경계: `finalized_until = (stream_progress에 저장된 지금까지의 최대 event_time) − H` (H 제안 10분, 5단계 시작 전 확정). 상태를 DB에 저장하므로 재시작해도 이어진다.
  - 이벤트가 속한 창의 종료 시각 ≤ 도착 당시 `finalized_until`이면 late로 격리하고, 확정된 지표는 바꾸지 않는다.
  - 스트림 종료 후 `finalize` 작업이 `finalized_until`을 최대 event_time까지 올려 마지막 창을 확정한다.
  - Spark 내장 `withWatermark`는 **별도 실습 과제**로 두고, 임계보다 늦은 데이터의 실제 처리 결과를 실험으로 기록한다.
- **장애 모델과 주입 지점:**
  1. 마이크로배치 처리 중(쓰기 전) 종료
  2. sink 트랜잭션 커밋 직후, 체크포인트 확정 전 종료
  3. Kafka 브로커 재시작
  4. 체크포인트 디렉터리 유실(범위 밖: 정의된 보장 대상 아님, 복구 절차만 문서화)
  5. Kafka 보존 기간 초과로 오프셋 소실(범위 밖: 보존 기간을 실험 시간보다 길게 설정)
- **합격 판정:** 1~3 각 지점(지점별 3회 이상, 제안값)에서
  - manifest의 수용 대상 ID 집합과 `stream_events` ID 집합의 양방향 차집합 0, 중복 0. 단순 건수 비교는 쓰지 않는다.
  - `stream_metrics` = `stream_events`에서 같은 창 규칙으로 재계산한 값.
  - 모든 late 격리 건이 저장된 `finalized_until` 기준 규칙을 만족하고, late가 아닌 수용 건은 도착 당시 확정되지 않은 창에 속함.
  - 수용 대상 ID 집합은 manifest의 정상·재전송 메시지에서 late·future·깨진 메시지로 판정된 건을 뺀 집합으로 정의한다(late 판정은 도착 순서에 따라 달라질 수 있으므로 판정 기록을 근거로 사용).
- **전송 건 분류표:** 전송 = 수용 + 재전송 중복 + 깨진 메시지 + 지연 격리 + 미래 시각 격리. 합계가 일치해야 한다.

### 9.5 0단계 smoke test (F-18)
1. CSV 샘플 → MinIO 업로드 → Spark 읽기·Parquet 쓰기
2. 재생기 → Kafka → Structured Streaming → PostgreSQL 멱등 쓰기
3. dbt로 postgres·bigquery 두 target 각각 샘플 모델 빌드(bigquery는 7단계 착수 시)
4. Airflow에서 Spark 작업 1개 실행

---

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

### 10.2 2단계 — 지표 정의서 (H7·M5 반영)
| 지표 | 정의 (초안) | 주의 |
|---|---|---|
| 유효 세션 | 격리되지 않은 이벤트가 1건 이상인 세션 키 | 세션 키 규칙 4.4 |
| 세션 구매율 | 구매 세션 ÷ 전체 유효 세션 | 분모에 모든 세션 포함, 100% 초과 불가 |
| 조회 세션 구매율 | (조회와 구매가 모두 있는 세션) ÷ 조회 세션 | 조회 없는 구매 세션은 분자에서 제외, 그 비율은 별도 보고 |
| 단계 도달 퍼널 | 세션×카테고리 그레인에서 view·cart·purchase 각 단계 존재 여부 | 비순서, 단계 수 역전 가능 |
| 순서형 퍼널 | 같은 세션·**같은 상품**에서 view 시각 ≤ cart 시각 ≤ purchase 시각을 만족 | 뒤 단계 > 앞 단계면 오류 |
| 카테고리 귀속 | 세션×카테고리 그레인(한 세션이 여러 카테고리에 속할 수 있음) | 카테고리 합계 ≠ 전체(비가산) 표시 |
| 장바구니 → 구매(같은 세션) | 같은 세션에서 cart 이후 **같은 상품** purchase가 있는 (세션, 상품) ÷ cart가 있는 (세션, 상품) | — |
| 후속 구매 | cart 이후 **같은 사용자·같은 상품**의 purchase가 다른 세션에서 7일 이내(제안) 발생 | 관측 종료 7일 이내 cart는 판정 불가로 제외 |
| 주문 | 구매가 있는 세션 1개 | 제공자 설명 기반 |
| 근사 구매액 | 주문 내 purchase 이벤트 price 합 | 실결제 아님, 단위 미상 |
| 달력 월 리텐션 | 첫 구매 월 c 코호트 중 경과 월 m(m≥1)의 달력 월에 **첫 주문이 아닌 주문**이 있는 사용자 비율 | month 0은 표시하지 않음(자명한 100% 방지), 관측 끝을 넘는 칸은 비움 |
| 고정 추적 누적 재구매율 | 첫 구매 후 **D일(제안 60일) 안에** 두 번째 주문이 있는 사용자 ÷ 첫 구매 후 D일 이상 관측 가능한 사용자 | 우측 절단 사용자는 분모에서 제외 |
| 신규 구매자 | 관측 기간 안의 첫 주문 사용자 | 관측 시작 전 구매는 알 수 없음 |
| 첫 구매 카테고리 | 첫 주문 내 purchase_price_sum이 가장 큰 카테고리, 동률 시 category_id 사전순 | 규칙 버전 기록 |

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
1. **퍼널 (Q1):** 도달 퍼널과 순서형 퍼널을 함께 제시, 카테고리·가격대·요일로 분해. 카테고리 구매 주기 차이를 문제로 단정하지 않는다.
2. **장바구니 이탈 (Q2):** (세션, 상품) 단위로 같은 세션 구매 / 후속 구매 / 미구매 세 집단 비교(가격대, 카테고리, 세션 길이, 담은 상품 수, 시간대).
3. **카테고리 사분면 (Q3):** 조회 세션 수 × 구매율. 최소 표본 미달 항목은 별도 표시하고 사분면에서 제외.
4. **코호트 (Q4):** 달력 월 리텐션 히트맵 + 고정 추적 누적 재구매율, 첫 구매 카테고리별 비교.
5. **RFM (Q5):** 기준일 = 관측 마지막 날 다음 날 0시(UTC), 관측 창 = 전체 기간. **구매자만 대상**(비구매자는 별도 집단으로 수만 보고). R은 작을수록 높은 점수. 동점은 분위수 경계에서 같은 점수를 받도록 순위 기반 분위수로 처리. 세그먼트 규칙은 분포 확인 후 버전으로 고정.
6. **시간 패턴 (Q6):** 요일 × 시간대 히트맵.

### 10.6 6단계 — 결과 검증 (M6 반영)
- **독립 경로 정합성 대조:** 같은 숫자를 다른 테이블 경로로 계산해 비교(예: fct_orders vs fct_events 기준 주문 수).
- **정의 민감도:** 후속 구매 기간(예: 1·7·30일), 순서형 vs 도달 퍼널, 내용 동일 행 포함·제외, 극단 가격 제외 전후.
- **불확실성 표현:** 한 사용자의 여러 세션은 독립 표본이 아니므로 **사용자 단위 클러스터 부트스트랩**으로 비율 차이의 신뢰구간을 계산한다. 시간 패턴처럼 시간 의존성이 있는 비교는 날짜 블록 단위 재표본을 쓴다.
- **효과 크기와 실무적 의미:** 신뢰구간과 함께 차이의 크기를 보고하고, 의미 있다고 볼 최소 차이를 분석 전에 정한다. 대용량에서 작은 차이도 통계적으로 구별될 수 있음을 명시한다.
- **다중 비교:** 카테고리·시간대처럼 많은 비교를 할 때는 비교 수를 기록하고 보정 방법(예: 오발견률 제어)을 적용하거나 탐색적 결과로 표시한다.
- **탐색 결과 재확인:** EDA로 고른 후보는 다른 기간(예: 앞 3개월에서 발견 → 뒤 기간에서 확인)으로 재확인하고, 그래도 일반화 주장은 하지 않는다.
- **심슨의 역설, synthetic 혼입 검사, 이상값 영향 확인.**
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
- 증강 품질: real vs synth_clean 분포(이벤트 유형 비율, 세션 길이, 시간대, 카테고리, 가격 분위수). 허용 차이는 1회차 측정 후 정한다.
- 정제 품질: 결함 유형별 정밀도·재현율(분모: 해당 유형 주입 건수 / 해당 사유 처리 건수), 정상 행 오격리율(분모: 결함 없는 행 수). 가격은 ‘탐지’로만 집계.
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
| 디스크 부족 예상 | 증강 전 예상 용량 계산, 기준 미달 시 실행 거부 |
| 월별 스키마·허용값 차이 | 적재 실패 처리 후 차이 보고, 임의 변환 금지 |
| 품질 게이트 실패 | 게시 안 함, 직전 게시본 유지, 실패 run 스테이징 보존 후 조사 |
| 스트리밍 장애 | 9.4 장애 모델에 따라 재시작, 결과 ID 집합 대조 |
| Kafka 디스크 증가 | 보존 기간·용량 제한(실험 시간보다 길게) |
| 클라우드 비용 | 예산 알림 수신 시 Airflow DAG 일시 중지 → 실행 중 서버리스 배치 취소 → VM 중지 → 필요 시 실험 스택 destroy (순서대로) |
| Terraform 상태 불일치 | 원격 상태 잠금, 수동 변경 금지, `plan`으로 확인 후 정리 |

---

## 12. MVP와 제외 범위

### 12.1 로컬 MVP (1차 완성 조건)
- 2019년 10월: 수집·보존·날짜 분할·증강(1×, 3×)·정제·silver.
- PostgreSQL: 하루치로 시작해 실측 후 확장. 스타 스키마(dim_date, dim_time, dim_category, dim_user, dim_product_observed, fct_events, fct_sessions, fct_orders, fct_order_items) + 연습용 `dim_product_scd2` fixture + 마트(daily_kpi, funnel_reach, funnel_ordered, cart_abandonment, category_performance).
- Airflow `monthly_split`, `daily_batch`(검증 후 게시)로 10월 backfill.
- Kafka 재생 → Structured Streaming → 멱등 sink, 장애 주입 지점 1~3 실험.
- 분석: Q1~Q3 전 과정(10장 1~8단계) 보고서.
- 품질·증강·성능·스트리밍 리포트, README, 아키텍처·데이터 모델 그림.

### 12.2 확장
- 전체 기간, 코호트·RFM·시간 패턴(Q4~Q6).
- 클라우드 배포(7단계), BigQuery 전체 기간, 로컬 vs 클라우드 비교.
- CI(dbt 테스트, Terraform 검사).

### 12.3 제외
Kubernetes, 관리형 Airflow, 다중 클라우드, 머신러닝 모델, 증강 데이터 기반 비즈니스 결론, 원본 재배포.

---

## 13. 개발 단계 (게이트 방식, M10 반영)

### 13.1 게이트 종류
- **우회 불가 게이트:** 데이터 정확성(행 수 대조, ID 고유성, synthetic 혼입 0, 게시 전 테스트), 보안(비밀값, 공개 포트), 스트리밍 중복·누락 판정. 통과 전에는 다음 단계로 넘어가지 않는다.
- **축소 가능 게이트:** 성능·규모 목표(배수, 처리 속도, 기간). 통과하지 못하면 목표를 줄이고 사유를 기록한 뒤 진행할 수 있다.

### 13.2 단계표
기간은 투입 시간이 정해지지 않아 확정하지 않는다.

| 단계 | 학습 목표 | 내용 | 통과 조건 (우회 불가 / 축소 가능) | 실패 시 |
|---|---|---|---|---|
| 0. 준비 | — | Docker 설치, 버전 호환표·lock(8.2), smoke test(9.5) 1·4번, 메모리 기준 측정 | 불가: 호환표·lock, smoke test 통과 | 버전 조합 재선정 |
| 1. SQL + Python | SQL·Python | 10월 수집, 날짜 분할, 프로파일링(10.3), 지표 정의서 v1 | 불가: 행 수 대조·ID 고유성 / 축소: 프로파일 범위 | 샘플 축소 |
| 2. 데이터 모델링·DW | 모델링·DW | PostgreSQL + dbt 스타 스키마(하루치), SCD2 fixture, 검증 후 게시 | 불가: 6.6 테스트, 게시 실패 시 직전본 유지 확인 | 모델 단순화 |
| 3. Airflow | 배치 | monthly_split, daily_batch(초기 Python 처리 가능), backfill | 불가: 멱등성(같은 날짜 2회 동일), 게이트 실패 시 미게시 | 태스크 축소 |
| 4. Spark | 대용량 | 분할·증강·정제를 Spark로, 결함 fixture 정답 확정, 성능 실험 | 불가: 재현성(행 집합 해시), 결함 정밀도·재현율 산출 / 축소: 배수·기간 | 배수 축소 |
| 5. Kafka | 스트리밍 | 재생기, 멱등 sink, 늦은 이벤트 격리, 장애 주입 1~3 | 불가: 9.4 합격 판정 / 축소: 전송 속도 | 속도 하향 |
| 6. 분석 | 분석 | 10장 1~8단계(Q1~Q3 우선) | 불가: 수치 재현, synthetic 혼입 0, 10.6 검증 기록 | 질문 재정의 |
| **로컬 MVP 완료** | | 12.1 전체 | | |
| 7. 클라우드 (확장) | 배포 | bootstrap → 실험 스택 apply → 1일치 실행 → destroy, 비용 기록 | 불가: F-16, 비밀값·공개 포트 점검, 비용 상한 / 축소: 실행 범위 | 범위 축소·중단 |

- 6단계 분석은 2단계 마트가 생기면 작은 범위(Q1 퍼널)부터 먼저 시작할 수 있다.
- 1~3단계는 Spark 없이 진행 가능하도록 해, 어려운 기술 때문에 전체가 멈추지 않게 한다. 다만 우회 불가 게이트는 그대로 적용한다.

---

## 14. 검증 계획과 중단 기준

### 14.1 검증 항목
| 영역 | 방법 | 기준 (제안) |
|---|---|---|
| 원본 변경 감지 | raw 해시 재확인 | 변경 0건 |
| 적재 정확성 | 원본 행 수 vs bronze + 격리, source_event_id 고유성 | 완전 일치, 중복 0 |
| 증강 재현성·분리 | 정렬 행 집합 해시, ID 교집합 | 일치, 0건 |
| 정제 품질 | 결함 유형별 정밀도·재현율, 정상 오격리율 | 목표치는 fixture 결과 확인 후 설정 |
| DW 정확성 | 6.6 테스트, 표본 수작업 대조 | 전부 통과 |
| 배치 멱등성·게시 | 같은 날짜 2회 실행 비교, 실패 주입 시 게시본 유지 | 동일, 유지 |
| 스트리밍 정확성 | 9.4 장애 지점 1~3, ID 집합·창 집계 대조, 전송 건 분류표 | 중복·누락 0, 합계 일치 |
| 분석 신뢰성 | synthetic 혼입 검사, 10.6 검증 기록 | 혼입 0, 기록 존재 |
| 성능 | 9.2 조건 포함 측정 | 조건·분산 기록 |
| 배포 | F-16 | 실험 스택 잔여 0 |
| 비용 | 예산 대비 사용액, 한도 설정 확인 | 상한 이내 |

### 14.2 중단·전환 기준
- 로컬에서 Kafka + Spark Streaming + sink 동시 실행이 메모리 실측상 안정적이지 않으면 → 전송 속도·데이터 범위를 줄이고, 그래도 안 되면 스트리밍 실험을 클라우드 VM 단계로 옮긴다(이 경우 5단계를 7단계 이후로 재배치하고 MVP 정의를 갱신).
- 우회 불가 게이트를 통과하지 못하면 다음 단계로 가지 않는다. 축소 가능 게이트에서 막히면 목표를 줄여 진행하고 회고에 기록한다.
- 클라우드 비용이 예산 상한에 다가가면 11.3 종료 절차를 실행한다.
- 분석 질문이 데이터 한계로 답할 수 없으면 질문을 바꾸고 한계를 기록한다.

---

## 15. 착수 전 결정 사항

1. Docker 설치 방식(Docker Desktop + WSL 연동 vs WSL 내부 Docker Engine).
2. Kaggle 계정 사용 여부 또는 안내된 월별 파일 직접 다운로드.
3. 합성 데이터의 사용자 구성 방식(사용자 단위 복제 vs 세션 단위 추출).
4. 증강 배수 상한(1× → 3× → 10× 측정 후 결정).
5. (확정됨) 스트리밍 sink는 로컬·클라우드 모두 PostgreSQL serving. 클라우드 VM 크기는 5단계 로컬 실측 peak로 결정.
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
