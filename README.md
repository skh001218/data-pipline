# 이커머스 행동 로그 데이터 플랫폼 (기획 단계)

공개 이커머스 행동 로그(REES46, 2019-10 ~ 2020-04, 약 2억 8,500만 이벤트)로
데이터 엔지니어링과 데이터 분석 역량을 쌓기 위한 학습·포트폴리오 프로젝트의 **기획 저장소**입니다.
현재 **0단계(준비)는 완료**, **1단계(수집·bronze 분할)는 구현 중**입니다. raw·압축·CSV 처리, 중간 Parquet, bronze·격리 출력과 분할 검증 기능은 개별 검토를 통과했습니다. 게시·활성화 연결과 실원본 전체 처리·프로파일링 및 1단계 전체 게이트는 아직 완료하지 않았습니다.

## 학습 목표와 흐름
수집 → 원본 보존 → 날짜 분할 → 정제 → 데이터마트(스타 스키마) → 분석·인사이트

| 학습 목표 | 사용 기술 |
|---|---|
| SQL + Python | Python, SQL |
| 데이터 모델링·DW | PostgreSQL, dbt (스타 스키마, SCD2 연습) |
| 배치 파이프라인 | Apache Airflow |
| 대용량 처리 | Apache Spark |
| 스트리밍 | Apache Kafka + Spark Structured Streaming |
| 클라우드 배포 | Google Cloud (GCS, BigQuery, 서버리스 Spark), Docker Compose, Terraform |
| 데이터 분석 | 퍼널·장바구니·카테고리·코호트·RFM·시간 패턴 분석, Metabase |

## 문서
- [`docs/plan.md`](docs/plan.md) — **현재 기준 기획서(v15)**. v8(AI 리뷰어 승인 구현 기준선)에 1단계 구현 정합(부록 H~N)을 반영.
- [`docs/history/`](docs/history/) — 이전 버전(v1~v14)과 초기 대안 3안. 버전별 변경 내역은 기획서 부록 A~N.

## 설계 규칙 검산 코드 (`sim/`)
스트리밍 sink의 순서·경계·중복 규칙을 순수 Python 논리 모델로 검산한 코드입니다.
**Spark·Kafka·PostgreSQL 통합 실행 결과가 아닙니다.**

```bash
cd sim
python3 stream_sink_sim_v6.py        # 고정 fixture 25종 + 무작위 스트림 500개
python3 mutation_check_v6.py         # 의도적 결함 변형 탐지율
python3 generation_isolation_check.py  # 재생 세대 분리 검산
```
`sim/history/`는 이전 버전 검산 코드입니다.

## 0단계(준비) 실행 방법
```bash
cp .env.example .env              # 비밀번호 등 값 채우기 (git 제외)
uv sync                           # Python 3.13 가상환경
docker compose up -d --wait postgres
uv run pytest -v                  # smoke test + 저장소 계약 시험
bash scripts/install-git-hooks.sh # 커밋 전 비밀값 검사
```
결과: [`docs/stage0/report.md`](docs/stage0/report.md), 버전 후보: [`docs/stage0/versions.md`](docs/stage0/versions.md)

## 데이터 출처
eCommerce behavior data from multi category store — REES46 Marketing Platform (Kaggle).
원본 데이터는 이 저장소에 포함하지 않으며, 사용 시 출처를 표기합니다.
