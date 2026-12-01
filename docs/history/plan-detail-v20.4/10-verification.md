# 검증 계획·착수 전 결정·참고 자료 (원문 14~16장)

> v17 분리본. 기획서 v16.1(`docs/history/plan-v16.1.md`) 1096~1149행을 **문구 그대로** 옮겼다. 본문의 장·절 번호(예: 9.4)는 원문 번호이며, 위치는 `docs/plan.md`의 문서 지도를 본다.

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
