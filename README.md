# Data-Pipline

**내 DB를 연결하면, Slack에 자연어로 요청해서 데이터 마트를 만들고 조회하는 범용 데이터 마트 서비스**입니다. 학습·포트폴리오 프로젝트로 만들고 있습니다.

- 이용자는 웹에서 **자기 DB를 읽기 전용 계정으로 연결**합니다.
- Slack에서 "카테고리별 일 매출 마트 만들어 줘"처럼 요청하면 LLM이 마트를 설계하고, 필요한 정의를 되묻고, 자동 검증한 뒤 **사람이 승인해야** 만들어 게시합니다.
- 게시된 마트는 Slack에서 자연어로 조회(꺾은선·막대·누적 막대·히트맵·표와 요약)하고, 웹 DB Explorer에서 데이터·계보·생성 SQL을 확인합니다.
- 특정 업종에 묶이지 않습니다. Online Retail II, REES46, 게임 예제 데이터는 **시연·검증용 예제 원천**입니다.

## 누가 무엇을 하나요

| 역할 | 하는 일 |
|---|---|
| 관리자(서비스 제공자) | 서비스를 쓸 이용자 이메일을 등록·해제합니다. DB 연결이나 이용자 데이터 열람은 하지 않습니다 |
| 이용자(서비스를 쓰는 회사의 사람) | 이메일 인증 번호로 로그인 → 자기 DB 연결 추가 → Slack 사용자 등록 → Slack에서 마트 요청·승인·조회 → 웹에서 마트 확인 |

```mermaid
flowchart LR
    admin["관리자 · 이용자 이메일 등록"] --> login["이용자 · 인증 번호 로그인"]
    login --> connect["웹 · 내 DB 연결 (읽기 전용)"]
    connect --> ingest["원천 등록 · 수집"]
    ingest --> ask["Slack · 자연어로 마트 요청"]
    ask --> design["LLM 설계 · 재질문 · 자동 검증"]
    design --> approve["사람 승인 [만들기]"]
    approve --> publish["마트 게시"]
    publish --> query["Slack · 자연어 조회 · 차트"]
    publish --> explore["웹 · 데이터·계보·생성 SQL"]
```

## 현재 상태

기획 v22 기준입니다. **main 반영은 운영 배포나 단계 통과를 뜻하지 않습니다.**

| 기능 | 반영·검증 상태 | 남은 확인 |
|---|---|---|
| 배치 수집·마트 | 수집·검증·게시 코드 반영. 격리에서 Bronze → Silver → Gold와 독립 집계 대조 | 운영 통합 설치와 연속 갱신 수락 |
| 실시간 | Kafka/Flink 처리, 복구, Bronze 합류·일 마감의 지정 사례 격리 검증 | 실제 규모·지연(AC-R09)·실시간 Slack 수락(AC-R10) |
| Slack | 1단계 실제 연결·제한된 읽기 확인 기록. 등록 원천 기반 2단계 설계→승인→게시→조회, 다차원과 PNG(#443)는 격리 검증 | 범용 경로와 새 차트의 운영 Gateway 적용·실제 Slack 수락 |
| DB Explorer | 이용자별 연결, Resend OTP, 게시된 국가별 일 매출 미리보기 코드 반영(#440·#442·#444). 격리 브라우저 검증 범위는 [보호된 배포](docs/proposals/db-explorer/protected-deployment.md) 참조 | 각 설치에서 실제 계정·DB 권한·공개 경로 종단 확인 |

상시 운영과 통합 수락(I1~I3)은 별도 단계입니다. [단계와 통과 조건](docs/plan.md#5-단계와-통과-조건-요약)

## 아키텍처

아래는 내부 데이터 처리 구성입니다(기획 v22). 그림의 운영 DB·앱 로그 자리에 이용자가 연결한 원천이 들어갑니다. 배치와 실시간 Bronze는 각자의 Iceberg 카탈로그에 저장하고, 테이블마다 쓰는 쪽을 하나로 고정합니다. 다음 날 마감 배치는 실시간 Bronze를 읽기 전용으로 읽어 확정값을 계산합니다.

```mermaid
flowchart LR
    ops["이용자 운영 DB · 예: Online Retail II"] --> ingest["Airflow · 증분 추출 / CDC"]
    ingest --> batch["배치 Bronze · Iceberg SqlCatalog"]
    batch --> silver["Silver · 정제"]
    silver --> publish["dbt · 품질 검사 · 원자 게시"]
    publish --> gold["마트 PostgreSQL · Gold"]
    logs["앱 로그 · 예: REES46"] --> bit["Fluent Bit"]
    bit --> kafka["Kafka · Schema Registry"]
    kafka --> flink["Flink · 워터마크 / 체크포인트"]
    kafka --> dlq["DLQ · 거부 레코드"]
    flink --> dlq
    flink --> rt["ClickHouse · 잠정 마트"]
    flink --> cache["Redis · 최신값 캐시"]
    flink --> bronze["실시간 Bronze · Iceberg HadoopCatalog"]
    bronze -->|읽기 전용| close["다음 날 배치 마감"]
    close -->|확정 버전| rt
    slack["Slack · Data-Pipline"] <-->|요청 · 확인| hermes["Hermes 봇"]
    hermes --> elp["elp · 권한 / 검증 / 실행"]
    gold --> elp
    rt --> elp
    elp -->|승인 후 결과 게시| slack
    ops --> explorer["DB Explorer · 읽기 전용"]
    gold --> explorer
    rt --> explorer
```

2단계 최소 범용 시연은 격리 PostgreSQL 원천 → Iceberg Bronze → SQLite Silver → PostgreSQL Gold와 가짜 Slack 전송기를 사용했습니다. 예제 원천으로 Online Retail II, REES46, 게임 예제를 씁니다. [통합 설치 상세](docs/plan-detail/integration.md) · [2단계 격리 시연](docs/stage2-minimal-generic-demo.md)

## 디렉터리 안내

| 위치 | 내용 |
|---|---|
| [src/ingest/](src/ingest/), [src/lake_io/](src/lake_io/) | 수집·정제, 원본 보존과 레이크 입출력 |
| [src/generalization/source_v2/](src/generalization/source_v2/), [dbt/](dbt/), [sql/](sql/), [dags/](dags/) | 소스 설정·범용 마트 연산, DW 모델·SQL, Airflow DAG |
| [realtime/](realtime/), [src/serving/](src/serving/) | 수집·스트림 처리·일 마감, 실시간 조회 |
| [src/nl_mart/](src/nl_mart/) | 자연어 설계, 승인·게시, 등록 지표 조회와 차트 |
| [db_explorer/](db_explorer/), [src/db_explorer/](src/db_explorer/) | 탐색기 화면·설치 구성, 인증·연결·카탈로그 |
| [examples/](examples/), [tests/](tests/), [docs/](docs/) | Retail·합성 게임 예제, 회귀 시험, 기획·운영 문서 |

## Slack 사용 흐름

**1단계 Retail 경로.** 승인된 채널에서 `@Data-Pipline 국가별로 하루 매출 마트 만들어 줘`라고 요청합니다. 같은 스레드에서 시간대·매출 기준 등 재질문에 답하고, 검토 카드가 보여 주는 게시 대상을 확인한 뒤 **[만들기]**를 누릅니다. 게시 후 국가별 일 매출을 기간과 함께 조회하고 확인 카드에서 **[보기]**를 누르면 도구가 스레드에 결과를 보냅니다. 설치가 허용한 범위를 벗어난 요청은 실행하지 않습니다. [Retail 예제](examples/i1-retail/README.md) · [한국어 응답 지침](docs/data-pipline-agent/turn-guidance.ko.md)

**2단계 범용 경로(격리 예시).** 등록·첫 적재를 마친 소스에 대해 다음 순서로 진행합니다. 이 명령은 별도 [결합 Gateway 재현 환경](examples/stage2-combined-startup/README.md)의 접두어이며, 일반 Slack 채널에 배포됐다는 뜻이 아닙니다.

1. 같은 스레드에 `stage2 design Total paid_amount by purchase day from game_demo.purchases`를 입력합니다.
2. 계산 예시를 확인하는 재질문이 나왔을 때 `stage2 answer {"example_calculation":"confirm"}`으로 답합니다. 카드에서 날짜 기준과 완료 결제 필터를 확인한 후 **[만들기]**를 눌러 게시합니다. 필터 선택이 제공되면 검증된 Silver에서 관측된 값만 고를 수 있습니다. 조건을 바꾸면 새 카드를 받아 승인하고, **[취소]**하면 게시가 중단됩니다.
3. 게시 후 `stage2 query Show daily purchase revenue from 2026-11-01 through 2026-11-10`을 입력하고 **[보기]**로 조회를 확인합니다.

계산 예시에 답하는 단계와 게시 승인에는 각각 별도 확인이 필요합니다. 버튼은 요청자·채널·스레드에 결속되고, 도구는 실행 직전에 권한과 승인 대상 버전을 다시 확인합니다. 격리 시연에서 대체 모델을 쓴 경우에는 시연 안내와 운영 로그에만 기록합니다.

합계·전체 건수·고유 건수 외에 평균 경과 시간, 다중 차원별 종료 비율, 키별 선집계 조인, 코호트 경과일 리텐션의 격리 구현이 있습니다. [일별 마트 시연](docs/stage2-minimal-generic-demo.md) · [종료 비율](docs/stage2-grouped-ratio.md) · [선집계 조인](docs/stage2-preaggregate-join.md) · [리텐션](docs/stage2-cohort-retention.md)

**#443 차트(격리 검증).** 등록된 마트의 시간·범주·지표를 사용합니다. 시간은 꺾은선, 범주 하나는 내림차순 막대, 시간×범주는 가산 지표일 때 누적 막대(그 외에는 히트맵), 범주 두 개는 히트맵이 기본입니다. “막대로”, “히트맵으로”, “표로”처럼 지정할 수 있으며, 선택한 축과 호환되는 요청만 적용합니다. 지표별 그림을 나눠 단위를 섞지 않습니다. 응답에는 해석한 지표·기간·기준·필터, 요약, 차트, 필요할 때 작은 표와 데이터 기준 시각이 나옵니다. 결과 행·표본은 LLM에 보내지 않습니다. PNG에는 `slack-charts`와 허용된 Noto Sans CJK KR 폰트가 필요합니다. [조회·시각화 계약](docs/stage2-slack-query-presentation.md)

## DB Explorer

1. **관리자(서비스 제공자)**는 발송 도메인과 Resend 키를 설정하고, 관리자 화면의 **이용자 관리**에서 이용자 이메일을 추가하거나 삭제합니다. 관리자와 등록된 이용자만 이메일 인증 번호를 받을 수 있습니다. 관리자 화면에는 DB 연결 기능이 없습니다.
2. **이용자**는 등록된 본인 이메일(예: `reader@example.invalid`)을 입력하고 **인증 번호 받기**를 누른 뒤, 본인 메일함의 6자리 번호로 로그인합니다. 외부 접근 게이트가 있는 설치라면 게이트 로그인과 탐색기 로그인은 별도입니다.
3. **운영 DB** 또는 **데이터 마트 DB → 연결 추가**에서 자기 PostgreSQL을 등록합니다. 허용된 대상을 선택하거나 호스트(예: `db.example.invalid`)·포트·DB 이름을 입력하고 **접속 주소 확인 → 이 주소로 계속**을 누릅니다. 외부 주소는 인증서와 호스트 이름을 검증하는 TLS `verify-full`을 사용합니다. 사설 CA가 필요하면 PEM 파일을 선택합니다. TLS 없이 연결할 수 있는 범위는 설치에서 사전 허용한 사설 경로로 제한됩니다.
4. 자기 읽기 전용 DB 계정과 비밀번호를 입력하고 **연결 등록**을 누릅니다. 연결은 이용자별로 저장되며 비밀번호는 서버에서 암호화합니다. 연결 등록으로 수집·첫 적재·마트 게시가 시작되거나 Slack 권한이 추가되지는 않습니다.
5. 설치에서 게시 근거가 확인된 마트는 **전문가 모드 → 데이터 마트 DB → `country_daily_sales`**에서 볼 수 있습니다. **개요**는 게시 버전과 행 수, **데이터**는 정렬·검색 가능한 미리보기(기본 20행, 최대 200행), **원천 계보**는 원천부터 Gold까지의 연결을 보여 줍니다. **생성 SQL**은 해당 버전의 검증된 실행 원문을 표시하며 근거가 없으면 **기록 없음**으로 표시합니다. 일반 PostgreSQL 연결에서는 권한 범위의 테이블을 읽기 전용으로 탐색합니다.

DB 소유자가 전용 로그인 역할을 준비할 때는 승인된 DB·스키마·테이블에만 `CONNECT`, `USAGE`, `SELECT`를 부여합니다. 탐색기는 직접 또는 다른 역할을 통해 받은 쓰기·생성 권한을 검사합니다. `PUBLIC`을 통해서만 받은 `TEMP`는 경고로 표시됩니다. 예시 식별자는 실제 대상에 맞게 교체합니다.

```sql
CREATE ROLE sample_reader LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
GRANT CONNECT ON DATABASE sample_db TO sample_reader;
-- 대상 DB(sample_db)에 접속한 뒤 실행합니다.
GRANT USAGE ON SCHEMA sample_schema TO sample_reader;
GRANT SELECT ON TABLE sample_schema.sample_table TO sample_reader;
```

비밀번호는 DB 소유자가 비밀 저장소 절차나 `psql`의 `\password sample_reader`로 설정합니다. SQL, 대화, Git에 남기지 않습니다.

DB 클라이언트에서 해당 계정으로 읽기 전용 접근을 확인하는 예시입니다.

```sql
SELECT sample_id, sample_value
FROM sample_schema.sample_table
ORDER BY sample_id
LIMIT 20;
```

[이용자별 PostgreSQL 연결 설치](docs/proposals/db-explorer/user-owned-connection-install.md) · [Resend 인증 설치](docs/proposals/db-explorer/resend-otp-install.md) · [DB Explorer 기획 v3.6](docs/proposals/db-explorer/plan.md)

## 로컬 확인

저장소 루트에서 Python 3.13과 `uv`로 실행합니다. 아래 시험은 Slack이나 실제 모델에 접속하지 않습니다.

```bash
uv sync --locked --no-install-project --extra slack-charts
uv run --no-sync pytest -q tests/test_data_pipline_query.py tests/test_registered_chart_query.py tests/test_stage2_query_planning.py
```

Docker Compose v2가 있으면 아래 블록으로 로컬 PostgreSQL만 기동해 확인할 수 있습니다. 전체 서비스의 설치 명령이 아닙니다. 임시 프로젝트 이름과 임의 루프백 포트를 쓰고, 이 블록이 만든 DB 볼륨만 제거합니다.

```bash
(
  set -eu
  umask 077
  work=$(mktemp -d)
  project="elp-readme-$(openssl rand -hex 6)"
  export HOST_UID=$(id -u) HOST_GID=$(id -g) LAKE_ROOT="$work/lake"
  export POSTGRES_USER=platform POSTGRES_DB=platform POSTGRES_PORT=0
  export POSTGRES_PASSWORD=$(openssl rand -hex 24)
  mkdir -p "$LAKE_ROOT/raw" "$LAKE_ROOT/data"
  trap 'docker compose -p "$project" down --volumes && rmdir -- "$LAKE_ROOT/data" "$LAKE_ROOT/raw" "$LAKE_ROOT" "$work"' EXIT
  docker compose -p "$project" config --services
  docker compose -p "$project" up -d --wait postgres
  docker compose -p "$project" exec -T postgres psql -X -v ON_ERROR_STOP=1 \
    -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c 'SELECT current_database(), current_user;'
)
```

DB Explorer 설치와 배치·실시간 통합 기동은 각각 [탐색기 설치](docs/proposals/db-explorer/protected-deployment.md)와 [통합 설치 기획](docs/plan-detail/integration.md)을 따릅니다. 이 예제로는 운영 설치나 운영 권한을 확인할 수 없습니다.

## 보안 원칙

- Slack 봇은 운영 원천 DB를 직접 쓰지 않습니다. Gold는 권한·대상·승인 버전에 결속된 게시 서비스로만 변경합니다.
- 비밀번호, 인증번호, 토큰과 API 키는 공개 설정·Git·대화·로그에 남기지 않습니다. 설치 비밀값은 접근을 제한한 파일 또는 비밀 저장소로 관리합니다.
- Slack 요청과 모델 응답은 자유 SQL 실행으로 이어지지 않습니다. 승인된 지표·열·조건 및 도구 실행 경로만 사용합니다. 탐색기는 읽기 전용 권한과 서버 검증 범위 안에서 동작합니다.
- 외부 DB 연결은 주소를 검증하고 검증된 목적지만 제한된 릴레이로 연결합니다. 내부·루프백·예약 주소로 우회하지 못하도록 검사하며, 사설 연결은 설치자가 명시적으로 허용한 경로만 씁니다.

## 기획과 이력

- [기획 v22](docs/plan.md) · [상세 기획](docs/plan-detail/) · [단계와 통과 조건](docs/plan.md#5-단계와-통과-조건-요약)
- [0단계 결과](docs/stage0/report.md) · [1단계 게이트](docs/stage1/gate-result.md) · [2단계 격리 시연](docs/stage2-minimal-generic-demo.md) · [통합 설치 I1~I3](docs/plan-detail/integration.md)
- [기획 이력](docs/history/) · [Retail 연결 예제](examples/i1-retail/README.md) · [실시간 구성](realtime/README.md)

예제 공개 원천은 **Online Retail II**와 REES46 Marketing Platform의 **eCommerce behavior data from multi category store**입니다. 원본 데이터는 별도로 확보합니다. 저장소 이름은 `data-pipline`입니다(옛 이름 `ecommerce-log-data-platform`).
