# 기술 구성·저장소 계약 (원문 8장)

> v17 분리본. 기획서 v16.1(`docs/history/plan-v16.1.md`) 478~569행을 **문구 그대로** 옮겼다. 본문의 장·절 번호(예: 9.4)는 원문 번호이며, 위치는 `docs/plan.md`의 문서 지도를 본다.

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
