# Stage 2: 키별 선집계 조인 (격리)

`JoinPlan`은 1행의 기준이 되는 등록 관계와 키, 선택 속성, 그리고 미리 집계할 가지를 정의합니다. 가지에는 승인된 관계 방향(가지 FK → 기준 PK), 정확히 그 FK 하나인 그룹 키, 측정값, 선택적 텍스트 등호 조건만 사용합니다. 원본 간 조인이나 그룹 키 확장은 받지 않습니다. 게임·Retail 전용 컬럼은 구현에 없습니다.

먼저 기준·가지의 행 식별 키 유일성과 모든 가지 FK가 기준에 존재하는지 검사합니다. 가지를 각각 키별로 집계한 뒤, 가지 키의 유일성을 재검사하고 기준에 LEFT JOIN합니다. 원본 3행 × 2행을 먼저 조인해 6행으로 늘리는 요청은 지원하지 않습니다. 동일 금액의 서로 다른 행은 각각 합산합니다. 수치 측정값의 결측은 0, 최근 시각의 결측은 NULL입니다. `sum_elapsed_seconds`는 두 `TIMESTAMPTZ`가 모두 있는 행의 UTC 경과 초만 더합니다.

`Stage2JoinPublication`은 등록 ID·버전·객체와 공통 적재 작업·Silver 지문·계획·게시 대상을 승인에 결속합니다. 기존 `SourceJobs` 수집기가 모든 선택 관계를 하나의 PostgreSQL 읽기 전용 REPEATABLE READ 트랜잭션에서 수집하고 첫 적재 영수증을 함께 저장합니다. 조인 경로는 하나의 레지스트리 읽기에서 동일한 집합을 검증하며 관계별 영수증을 나중에 조합하지 않습니다. 승인 전 행 읽기·게시 0회. 승인 후 지정한 열만 읽고 게시 직전 권한과 같은 Silver 지문을 재검사합니다.

## 격리 수락

- `tests/test_stage2_preaggregate_join.py`: 키·출력 grain 검증 및 3×2 fan-out 거부.
- `tests/test_db_explorer_stage2_snapshot_receipt.py`: 공통 스냅샷 영수증과 불일치 거부.
- `tests/test_stage2_game_player_summary_e2e.py`: 제공 원본 SQL을 독립 일회용 PostgreSQL에 적용하고, 두 개의 별도 CTE 집계 후 LEFT JOIN한 결과와 로컬 게시본을 전수 대조합니다. 절대 경로의 `STAGE2_GAME_SOURCE_SQL`이 필요합니다.

로컬 게시만 포함합니다. 운영 Gold, Slack Gateway/모델, 등록된 지표의 NL 조회와 리텐션은 포함하지 않습니다.
