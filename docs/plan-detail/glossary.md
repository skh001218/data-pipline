# 용어와 이름 규칙

> 정본 v21. 모든 현재 기획 문서는 이 이름을 쓴다. 옛 이름은 §4 대응표로 찾는다.

## 1. 경로와 계층
| 이름 | 뜻 |
|---|---|
| 배치 경로 | 운영 DB → 추출 → bronze → silver → gold → 품질 검사 → 서빙. Airflow가 10분마다(제안값) 돌린다. `batch-pipeline.md` |
| 실시간 경로 | 앱 로그 → 수집기 → Kafka → Flink → 실시간 저장소 → 서빙. 같은 로그를 bronze에도 쌓는다. `realtime-pipeline.md` |
| 서빙 | 지표 목록 등록과 Slack 조회. `serving-slack.md` |
| 자연어 마트 설계 | Slack 자연어 요청 → LLM 초안 → 재질문 → 자동 검증 → 사람 승인 → gold 게시. `nl-mart.md` |
| raw | 완료 단계의 원본 파일(zip, CSV 등). 그대로 보존한다 |
| bronze | 받은 그대로의 데이터. **Iceberg 테이블** `bronze.<source>_<table>`. 지우지 않는다 |
| silver | 정제·통합한 데이터. PostgreSQL `silver` 스키마(공통 사건, 현재 상태, SCD2 차원) |
| gold | 마트 계층. PostgreSQL `gold_<source>` 스키마. **확정(공식) 숫자** |
| 마트 | 조회용 결과 테이블. 그냥 "마트"라고 하면 gold 마트다 |
| gold 마트 | 배치 경로가 만드는 마트. 범용 연산 또는 LLM SQL로 만든다 |
| 실시간 마트 | 실시간 경로가 만드는 정해진 목록의 마트. ClickHouse `rt.*`. **잠정** 숫자이며 다음 날 확정된다 |
| 잠정 / 확정 | 실시간 마트 값의 상태(`provisional` / `final`). 확정은 배치가 bronze로 다시 계산한 값 |
| 지표 목록 | Slack에서 조회할 수 있는 지표의 정의 목록. gold는 MetricFlow, 실시간은 실시간 지표 정의 |

## 2. 구성 요소와 데이터
| 이름 | 뜻 |
|---|---|
| 운영 DB | 데모용 PostgreSQL(기존 프로젝트 PG와 분리). 주문·고객·상품 등. 실제 서비스 DB가 아니다 |
| 앱 로그 | 재생기가 쓰는 사용자 행동 로그 파일(JSON Lines) |
| 재생기 | 원본 파일을 원래 시각 순서로 다시 내보내는 도구. 운영 DB에 INSERT하거나 앱 로그를 쓴다 |
| 변경 시뮬레이터 | 운영 DB에 UPDATE/DELETE(주문 취소, 등급 변경 등)를 넣는 도구 |
| 배치 수집기 | 운영 DB에서 증분·CDC로 추출해 bronze에 쓰는 Python 작업 |
| 수집기 | 실시간 경로에서 로그를 Kafka로 보내는 도구. 기본 Fluent Bit |
| 소스 | 데이터 출처 하나(`source_id`). 예: `shop_demo` |
| 소스 설정 | 소스마다 하나인 YAML(`contract_version: 2`). 연결, 테이블, 관계, 업무 정의, 마트. 사람이 직접 쓰는 필수 절차가 아니다 |
| 범용 연산 | aggregate, ratio, rank, sequence, recurrence, window |
| 연산 경로 / LLM SQL 경로 | 자연어 마트 설계의 두 경로. LLM SQL 마트는 `op: custom` |
| 승인 카드 | Slack에서 사람이 [만들기] / [수정] / [취소]를 누르는 카드 |
| 사람 승인 | 승인 카드에서 [만들기]를 누른 것. 이 전에는 실행·게시하지 않는다 |
| Hermes 봇 | Slack에서 대화하는 봇. Hermes Agent 전용 프로필. elp 도구만 부를 수 있다 |
| elp 도구 계층 | Hermes 봇이 부르는 우리 코드(MCP 서버 또는 CLI). 안전 규칙, 실행, Slack 결과 게시를 맡는다 |
| 결과값 처리 a | 조회 결과·예시 행은 도구가 Slack에 직접 올리고 LLM에는 보내지 않는 방식 |
| 구독 / API / 가짜 LLM | Hermes 봇의 LLM 실행 방식. 로컬 / 클라우드 / CI·시험 |
| 하네스 | 가짜 LLM을 끼워 정해진 사례(H-01~H-14)를 자동으로 돌리는 시험 장치 |
| 정답지(오라클) | 시스템과 따로 계산한 기대값. 결과 대조의 기준 |
| DLQ | 깨진 이벤트를 버리지 않고 모아 두는 곳. Kafka `shop.events.dlq` + `bronze.shop_events_dlq` |

## 3. 번호 규칙
| 접두 | 뜻 | 문서 |
|---|---|---|
| B0~B5 | 배치 경로 단계 | `batch-pipeline.md` §13 |
| L1~L6 | 자연어 마트 설계 단계 | `nl-mart.md` §11 |
| R0~R6 | 실시간 경로 단계 | `realtime-pipeline.md` §14 |
| I1~I3 | 통합 설치 단계 | `integration.md` §4 |
| C1~C3 | 클라우드 단계 | `cloud.md` §5 |
| AC-B·AC-L·AC-R | 수용 조건 | 각 문서 |
| H-01~ | 가짜 LLM 하네스 사례 | `nl-mart.md` §12 |
| D-01~ | 확정된 결정 | `docs/plan.md` §7 |
| U-01~ | 아직 정하지 않은 것 | `docs/plan.md` §8 |
| 0~6단계, G0~G2 | 완료된 단계(이력) | `completed-foundation.md` |

## 4. 옛 이름 대응표 (v20.4 이전 → v21)
| 옛 이름 | 새 이름 |
|---|---|
| 18장 "운영 DB 기반 범용 마트", `12-generic-db-mart.md` | `batch-pipeline.md`(배치), `nl-mart.md`(자연어), `serving-slack.md`(조회) |
| 17장 "범용화", `11-generalization.md` | 완료된 G0~G2만 `completed-foundation.md`에 요약. 나머지는 이력 |
| P0~P5 | B0~B5 |
| N1~N6(자연어 마트 단계) | L1~L6 |
| P8 클라우드 | C1~C3 |
| P6 Slack 연결, P7 증명 시험 | 없음(v20.3에서 삭제). Slack 연결은 L6·R6, 엔진 검증은 B3 단위 시험 |
| G3 지표·Slack 메뉴, G4 자연어+확인 | 독립 단계 없음. 보존 브랜치(#139·#140)를 L1·L3·L6에서 재사용 |
| G5 실시간 | 실시간 경로(R0~R6)로 다시 정의 |
| G6 GCP 관리형, 7단계 클라우드 | C1~C3 |
| N-01~N-11 | AC-B01~AC-B11 |
| N-12 / N-13 | AC-L08 / AC-L09 |
| N-14 / N-15 | AC-B12 / AC-B13 |
| N-16~N-22 | AC-L01~AC-L07 |
| 18.19 결정 #1~#20 | D-01~D-14, U-01~U-05(`docs/plan.md` §7·§8의 "옛 번호" 열) |
| 설정 v2, 소스 계약 v2, 설정 YAML | 소스 설정 |
| 원본 보존 영역(`lake_io`) | bronze(Iceberg). `lake_io`는 완료 단계 파일에만 남는다 |
| `gsilver`, `gmart_<source>` | `silver`, `gold_<source>` |
| `generic_refresh` DAG | `batch_refresh`, 하루 1회 `batch_daily_close` |
| 확인 카드 | 승인 카드 |
| Slack A 명령 / B 메뉴 / D 자연어+확인 | 명령 조회(개발용) / 없음(v21.4 삭제) / 자연어 조회 |
| LLM 공통 어댑터, 구독 CLI 하위 프로세스 | Hermes 봇 + elp 도구 계층(v21.3) |
| `@mart-bot`, 직접 만든 Bolt 봇 | Hermes 봇(v21.3) |
| 데모 운영 DB | 운영 DB(데모) |
| 스트리밍(5단계) | 완료된 5단계 Kafka. 현재 실시간 경로와 구분한다 |
