# 클라우드 (C단계)

> 정본 v21. 용어는 `glossary.md`를 따른다. 전체 그림은 `docs/plan.md`.
> 목표: 로컬에서 만든 **배치 경로, 실시간 경로, 자연어 마트 설계, Slack 조회**가 GCP **관리형 서비스**에서 같은 방식으로 돌아가고, 결과가 로컬과 같음을 보인다(D-18).
> 비용이 드는 단계다. 결제 계정, 월 예산, 지역, 착수 시점은 사용자가 정한다(U-04). 정하기 전에는 아무 자원도 만들지 않는다.

## 1. 원칙
- **관리형 우선**: 서버(VM)를 직접 운영하지 않는다. 관리형이 없거나 기능이 부족한 부분만 표에 이유를 적고 예외로 둔다.
- **같은 코드, 같은 소스 설정**: 로컬과 같은 코드와 소스 설정을 쓴다. 실행 환경만 옵션으로 바꾼다.
- **인프라는 Terraform으로만** 만들고 지운다. 콘솔에서 손으로 만든 자원은 두지 않는다(결제 계정 연결 같은 최초 1회 작업은 기록으로 남긴다).
- **비용 통제**: 예산 알림, 서비스별 상한, 실험이 끝나면 `terraform destroy`, 삭제 후 잔여 자원 0 확인.
- **LLM은 클라우드에서만 API 과금을 허용한다**(D-06). 상한을 넘으면 차단한다.

## 2. 대응표

| 로컬 | GCP | 관리 수준 | 확인할 것 |
|---|---|---|---|
| 운영 DB(PostgreSQL) | Cloud SQL for PostgreSQL | 관리형 | 논리 디코딩 플래그, 지원 출력 플러그인 |
| 배치 수집기 | Cloud Run 작업(같은 컨테이너) | 관리형 | 실행 시간 상한 |
| Airflow | Cloud Composer | 관리형 | 최소 비용 구성 |
| bronze(Iceberg) | Cloud Storage + Lakehouse 런타임 카탈로그(Iceberg REST) | 관리형 | Flink·BigQuery 읽기·쓰기 호환(일부 Preview) |
| silver·gold(PostgreSQL) + dbt | BigQuery + dbt-bigquery | 관리형 | 범용 연산 SQL의 방언 차이 |
| 지표 목록(MetricFlow) | MetricFlow(BigQuery 연결) | 라이브러리 | — |
| 앱 로그 + 수집기(Fluent Bit) | Cloud Run 서비스(재생기 + Fluent Bit 컨테이너) | 관리형 실행 환경 | Fluent Bit 자체는 관리형 제품이 없다. 컨테이너로 실행한다 |
| Kafka | Managed Service for Apache Kafka | 관리형 | 파티션·보관 설정, 비용 |
| Schema Registry | Managed Kafka의 Schema Registry | 관리형(Preview) | Avro 지원, GA 여부 |
| Flink | BigQuery Engine for Apache Flink | 관리형(Preview로 보임) | 사용 가능 여부와 상태. 안 되면 U-07의 대안 |
| ClickHouse | ClickHouse Cloud(GCP Marketplace) | 외부 회사 관리형 | 계약·비용, 네트워크 연결 |
| Redis | Memorystore | 관리형 | 최소 크기 비용 |
| Hermes 봇 + elp 도구 계층 | Cloud Run 서비스(Socket Mode) | 관리형 실행 환경 | 상시 연결 유지, Hermes를 컨테이너로 실행하는 방법 |
| LLM | 제공사 API | 외부 과금 | 제공사·예산은 사용자 결정(U-06) |
| 비밀값 | Secret Manager | 관리형 | — |
| 이미지 | Artifact Registry | 관리형 | — |
| 감시·로그 | Cloud Monitoring·Logging | 관리형 | — |

- 서비스 상태는 2026-12-01 검색 기준이다(`realtime-pipeline.md` §17). 착수할 때 공식 문서로 다시 확인한다.

**관리형 Flink를 쓸 수 없을 때의 대안 (U-07)**
| 대안 | 장점 | 단점 |
|---|---|---|
| Dataproc의 Flink 구성 요소 | GCP 안에서 같은 Flink 코드 | 클러스터를 우리가 관리한다(반관리형) |
| 외부 관리형 Flink(예: Confluent Cloud) | 완전 관리형 | 외부 계약이 하나 더 생긴다 |
| Dataflow(Apache Beam)로 다시 작성 | GCP 대표 관리형 스트리밍 | 로컬과 코드가 달라져 결과 대조가 어려워진다 |

## 3. LLM API (클라우드 전용)
| 항목 | 규칙 |
|---|---|
| 연결 | 클라우드 Hermes 봇이 API 제공사 모델을 쓴다. elp 도구 계층과 안전 규칙은 로컬과 같다(`nl-mart.md` §3) |
| 키 | Secret Manager에만 둔다. 코드·로그·Slack에 출력 금지 |
| 상한 | 월 예산, 하루 호출 수, 요청당 토큰. 넘으면 차단하고 실패 안내(사유와 다시 시도할 시점)를 올린다. 값은 사용자가 정한다 |
| 전송 범위 | 로컬과 같다. 데이터 행, 결과값, ID, IP, URL은 보내지 않는다 |
| 안전 | 사람 승인 전 실행·게시 차단, 하네스 회귀 시험 통과가 먼저다 |
| CI | 가짜 LLM만 쓴다 |

## 4. Terraform
- 모듈 예시: `bootstrap`(상태 버킷·API·배포 계정), `network`, `secrets`, `data`(Cloud SQL, GCS, Lakehouse 카탈로그, BigQuery), `streaming`(Managed Kafka, Flink, Memorystore), `apps`(Cloud Run, Composer), `budget`(예산 알림). 구성은 데브가 정한다.
- 외부 서비스(ClickHouse Cloud, LLM API)는 제공 Terraform provider가 있으면 쓰고, 없으면 수동 절차를 기록한다.
- 실험이 끝나면 `terraform destroy` 후 남은 자원을 목록으로 확인한다(잔여 0).

## 5. 단계 C1~C3

> C1은 로컬 통합 설치 I3 통과 뒤 시작한다(D-34, `integration.md`).

| 단계 | 내용 | 통과 조건 | 실패 시 |
|---|---|---|---|
| C1 기반 + 배치 | Terraform 기반, 비밀값, 예산 알림, 배치 경로(Cloud SQL → 수집기 → bronze → BigQuery → gold) | 로컬과 행 수·키 집합·마트 체크섬이 같거나 차이를 원인별로 기록. 잔여 자원 0 | 배치 경로를 고칠 때까지 C2로 가지 않는다 |
| C2 실시간 | Managed Kafka + Registry, Flink, ClickHouse Cloud, Memorystore, Iceberg 적재 | 같은 재생 입력에서 분류 ID 집합·창 집계·확정값이 로컬과 같다. 장애 지점 ①②③ 복구 결과 동일. 잔여 자원 0 | 관리형 Flink를 못 쓰면 U-07 대안 중 사용자가 고른 것으로 한다 |
| C3 자연어 + Slack | Hermes 봇(API 모델) + elp 도구 계층, 승인 흐름 | 하네스 필수 사례 통과(가짜 LLM), 승인 전 실행·게시 0, 예산 상한 초과 시 차단, 조회 결과 = 마트 직접 집계 | API를 끄고 C2까지의 결과만 둔다(Slack 조회는 로컬에서 시연) |

- 각 단계의 실제 실행은 사용자 비용 승인 뒤에 한다. 실험 스택은 단계가 끝나면 지운다.

## 6. 보류·결정 필요
- U-04: 결제 계정 연결 시점, 월 예산 상한, 지역, 착수 시점
- U-06: LLM API 제공사와 예산
- U-07: 관리형 Flink를 쓸 수 없을 때의 대안
- 결과물(데모 URL 등) 외부 공개 범위
