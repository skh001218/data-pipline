# 0단계 버전 호환표 (후보) — 기획서 8.2, F-18

- 조사일: 2026-11-19. 출처는 각 프로젝트의 공식 배포처(PyPI, Docker Hub, Maven Central, Apache 다운로드 서버, GitHub Releases, Terraform Registry)와 Spark 4.3.0 공식 문서.
- **후보 버전**일 뿐이며, 각 기술을 착수하는 단계의 smoke test(기획서 9.5)를 통과하면 "확정"으로 바꾼다.
- "확정"은 0단계 smoke test로 실제 실행해 본 항목만 표시했다. 나머지 조합의 호환은 아직 주장하지 않는다.

## 기준 런타임

| 항목 | 후보 | 근거 | 상태 |
|---|---|---|---|
| 프로젝트 Python | **3.13** (호스트 3.13.18, uv 관리) | dbt-bigquery 1.12.4의 PyPI 분류자가 3.10~3.13까지만 표시. Airflow 3.4.0, PySpark 4.3.0, dbt-core 1.12.7은 3.14까지 표시. 모두가 겹치는 최신은 3.13 | 0단계 확정 |
| 패키지 관리 | uv 0.13.9, `uv.lock` | lock 파일로 재현 | 0단계 확정 |
| 컨테이너 런타임 | Docker Engine 29.10.0, Compose v5.8.0 | 설치·`hello-world` 확인 | 0단계 확정 |
| 시험 컨테이너 이미지 | `python:3.13.13-slim` | 저장소 계약 시험에 사용 | 0단계 확정 |

## 저장·DW

| 항목 | 후보 | 근거 | 상태 |
|---|---|---|---|
| PostgreSQL | **18.7** (`postgres:18.7`) | Docker Hub 공식 이미지의 최신 안정 메이저. 19는 rc 단계(19rc2)라 제외 | 0단계 확정(접속·advisory lock 시험) |
| psycopg | 3.3.x (`psycopg[binary]`) | uv.lock 3.3.9 | 0단계 확정 |
| PostgreSQL JDBC | 42.7.14 | Maven Central 최신 | 4·5단계 확인 |
| DuckDB (1~3단계 단독 작업) | 2.0.x | PyPI 2.0.0 (2026-10-21, 메이저 신규) | 1단계 확인. 메이저 초기판이라 문제 시 직전 1.x로 내림 |

## 변환·오케스트레이션

| 항목 | 후보 | 근거 | 상태 |
|---|---|---|---|
| dbt-core | 1.12.x | PyPI 1.12.7 | 2단계 확인 |
| dbt-postgres | 1.11.x | PyPI 최신 1.11.0 (어댑터는 core와 마이너가 다를 수 있음, 호환 범위는 착수 시 확인) | 2단계 확인 |
| dbt-bigquery | 1.12.x | PyPI 1.12.4 | 7단계 확인 |
| Airflow | **3.4.0** (`apache/airflow:3.4.0-python3.13`) | PyPI·Docker Hub 최신. 공식 constraints 파일로 설치 | 3단계 확인 |
| Airflow providers | google 22.9.0, postgres 7.1.2, apache-spark 6.3.4 | PyPI 최신 | 3·4·7단계 확인 |

> Airflow 2.x/3.x 결정: 3.x로 한다. 학습 자료가 2.x 기준이 많다는 점은 단점이지만, 신규 학습이라 최신 메이저를 쓴다. 3단계 smoke test(`catchup`, `depends_on_past`)에서 막히면 이 결정을 다시 본다.

## 대용량·스트리밍

| 항목 | 후보 | 근거 | 상태 |
|---|---|---|---|
| Spark | **4.3.0**, Scala 2.13 | Apache 다운로드 서버 최신. 공식 문서: "Spark runs on Java 17/21/25, Scala 2.13, Python 3.11+" | 4단계 확인 |
| Java | **21** (이미지 `apache/spark:4.3.0-scala2.13-java21-python3-ubuntu`) | Java 25는 25.0.3 미만 지원이 deprecated로 표시되어 21 선택 | 4단계 확인 |
| Spark–Kafka 커넥터 | `org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0` | Maven Central, Spark와 같은 버전 | 5단계 확인 |
| Kafka 브로커 | **4.4.0** (`apache/kafka:4.4.0`, KRaft) | Apache 다운로드·Docker Hub 최신. 4.x는 KRaft 전용 | 5단계 확인. 커넥터에 포함된 kafka-clients 버전과의 조합은 smoke test로 확인 |
| GCS 커넥터 | gcs-connector 3.1.x (hadoop3) | Maven Central 3.1.17 | 7단계 확인 |
| Spark–BigQuery 커넥터 | `spark-bigquery-with-dependencies_2.13:0.46.1` | Maven Central | 7단계 확인 |
| 저장소 인터페이스 라이브러리 | 로컬: 표준 라이브러리(`lake_io.LocalBackend`), GCS: `google-cloud-storage` 3.17.x | 로컬 백엔드는 의존성 없이 구현 | 로컬 0단계 확정, GCS 7단계 |

## 클라우드·기타

| 항목 | 후보 | 근거 | 상태 |
|---|---|---|---|
| Terraform | 1.17.2 | GitHub Releases | 7단계 확인 |
| Terraform Google provider | 8.12.x | Terraform Registry | 7단계 확인 |
| Metabase | v0.65.6 | Docker Hub `metabase/metabase` | 6단계 확인 |
| 비밀값 검사 | gitleaks v8.30.1 (`ghcr.io/gitleaks/gitleaks:v8.30.1`) | 0단계 실행 확인 | 0단계 확정 |

## 0단계에서 고정한 이미지 다이제스트

```
postgres@sha256:e754b839f447639b7004895f4d8a4bfcb4e9dbe3a1bc035f27f646562a16fd61
python@sha256:aa938a849bcb82dce8f49480f056ab82bf5c1c3ebc294f0430f37b6820e7f286
ghcr.io/gitleaks/gitleaks@sha256:c00b6bd0aeb3071cbcb79009cb16a60dd9e0a7c60e2be9ab65d25e6bc8abbb7f
```

## 컨테이너별 의존성 분리 원칙
Spark 이미지와 Airflow 이미지에 같은 라이브러리를 섞지 않는다. 프로젝트 `pyproject.toml`에는 호스트에서 쓰는 도구만 두고, 각 서비스 이미지는 단계별로 따로 고정한다.
