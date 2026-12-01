# 완료된 기반 (이력 요약)

> 정본 v21. 이미 끝난 단계와 그 결과 중 **지금 다시 쓰는 것**만 요약한다. 세부 규칙·결과는 이력 문서에 그대로 있다.
> 이력 위치: `docs/history/plan-detail-v20.4/`(00~12 세부 문서 원문), `docs/history/plan-v20.4.md`(직전 정본), `docs/stage0/`, `docs/stage1/`, `docs/stage5/`.

## 1. 완료된 단계 (축소된 범위, 사용자 확정 2026-11-27)
| 단계 | 확인된 결과 | 지금 다시 쓰는 것 |
|---|---|---|
| 0 준비 | Docker, uv/Python 3.13, PostgreSQL 18.7, 저장소 계층(`lake_io`), 비밀값 검사 | 개발 환경, gitleaks, 기존 PG 보호 규칙 |
| 1 수집·분할 | 2019년 10월 **42,448,764행**을 손실 없이 31개 날짜로 분할, 프로파일링, 지표 정의서 v1 | 결정적 이벤트 ID(`source_event_id`), 지표 정의(`docs/stage1/metrics-definition-v1.md`) |
| 2 DW | 스타 스키마(모델 14개, 검사 85건), SCD2 연습, 원자 게시. 10-01 실데이터 게시(1,244,245행) | 원자 게시, SCD2 규칙, dbt 검사 방식 |
| 3 Airflow | daily_batch로 10-01~10-24 DW 게시. 날짜별 dbt 모델 14개·검사 85건 통과 | Airflow 운영 경험, 실패 시 직전 게시본 유지 |
| 4 Spark | 10월 31일치 Spark 분할·정제, Python 결과와 행 수 일치, 결함 fixture 정밀도·재현율 | 결함 주입 평가 방식 |
| 5 Kafka | 실제 Kafka에서 합성 데이터로 장애 지점 1·2·3 복구 수락, producer 전송·ACK·바이트 일치 | 재생기, 분류 순서, 독립 참조 계산 오라클, 장애 지점 시험 방식(`realtime-pipeline.md` §16) |
| G0 REES46 이전 | 10-01~10-03 3,562,876행으로 마트 3종, 기존 게시본과 정렬 후 전행·체크섬 일치 | 파일 소스, B3 동등성 정답지 |
| G1 NASA 웹 로그 | 1,891,715행 = 정상 1,890,855 + 격리 860. 마트 3종 게시 | 파일 소스, B3 동등성 정답지 |
| G2 Online Retail II | 1,067,371행, 격리 0. 순금액·취소 금액·고객 집계 Decimal 대조 | 파일 소스, 운영 DB 데모 데이터 원본 |

**완료에서 하지 않은 것 (한계)**
- 10-25~10-31 DW 적재. 그래서 10월 전체 기준 마트와 기간 마트는 없다.
- 같은 날짜를 다시 실행해 최종 결과가 같은지 확인하는 검사. PASS로 쓰지 않는다.
- 과거 실패한 실행의 원래 결과는 그대로 보존한다.
- G2의 업무 정의 3개(시간대, 매출 부호, 취소 포함 주문 수)는 당시 개발자의 구현 가정이었다. 2026-12-01 사용자 결정 D-26으로 확정했다.

## 2. main에 병합된 준비 작업
| PR | 내용 | 이어지는 단계 |
|---|---|---|
| #378 | 사용자 단위 순서형 퍼널의 기간 귀속과 7일(168시간 이하 포함) 경계 | `batch-pipeline.md` §6.5 |
| #379 | 소스 설정 오프라인 검증(`elp source validate`), 합성 시험 19건 | B1 |
| #380 | 데모 DB용 파일 입력 매핑, 합성 시험 64건 | B1 |
| #381 | B0 CDC·겹침 증분 시나리오 미리보기와 단회 실행 준비, 합성 시험 72건. DB 접속 없음 | B0 |

## 3. 보존 브랜치 (main에 없음)
- 2026-11-30에 열린 초안 PR 235건이 병합 없이 닫혔다. 브랜치와 head 커밋은 보존돼 있다.
- 다시 쓸 것: 지표 목록·차트 생성 #139(메뉴 화면은 쓰지 않음), 자연어 조회 확인 #140, 초안 #144, 생성 확인 흐름 #181(L1·L3·L6), 추출·연산·조인·갱신 초안(B2~B5 정리 때 참고).

## 4. 보류
- 6단계 분석(Q1~Q3): 보류. 재개 여부는 U-11.
- 이번 범위에서 빼기로 한 것(사용자 승인 2026-11-23): 분석 Q4~Q6, Spark 전체 기간 처리, 다조건 성능 실험, Metabase 대시보드, 고급 통계 검증, CI 확장, 실데이터 결함 사본, 스트리밍 장시간 실험.

## 5. 코드 위치 (main) → 현재 단계

| 코드 | 내용 | 쓰는 단계 |
|---|---|---|
| `src/ingest/records.py`, `identity.py`, `archive.py` | 원본 읽기, 결정적 ID | B2, R1 |
| `src/ingest/silver.py`, `bronze_*.py`, `session_quality.py` | 정제·격리 규칙 | B2, B3 |
| `src/ingest/pg_load.py`, `pg_*_publish.py`, `publish_*.py` | 적재, 원자 게시, 실패 시 직전본 | B3, B5 |
| `src/ingest/scd2_*.py`, `dbt/stage2_scd2/` | SCD2 | B4 |
| `dbt/stage2/` | 스타 스키마, 마트 3종, 검사 85건 | B3 |
| `dags/monthly_split.py`, `dags/daily_batch.py`, `src/ingest/stage3_*.py` | Airflow 배치 | B5 |
| `src/generalization/`(request_*, transaction_*, generate.py) | G0~G2 마트 생성 | B3 동등성 기준 |
| `src/generalization/source_v2/`, `scripts/elp` | 소스 설정 검증기 | B1 |
| `src/generalization/p0_*.py`, `demo_*.py` | B0 시나리오, 데모 입력 매핑 | B0, B1 |
| `src/ingest/stream_*.py` | 재생기, Kafka 전송, 형식 검사, 분류, 장부, 체크포인트 | R1~R5 |
| `src/ingest/spark_*.py` | Spark 분할·정제(4단계) | 비교 기준 |
| `src/lake_io/` | 완료 단계 저장소 | 완료 단계 파일만 |
