# 격리 시연: 날짜·다중 차원별 종료 비율

`GroupedDailyPlan`은 등록된 DATE 또는 TIMESTAMPTZ+시간대, 두 개 이상의 등록된 그룹 열, 이용자 식별 열, 종료 시각 열, 종료 행에 적용할 비율별 카테고리 등호 조건을 받는다. 동작은 원래 Silver 행에서 시작하고, 그룹마다 전체 시작 행의 NULL 아닌 이용자를 중복 제거해 센다. 종료 시각이 NULL이 아닌 행만 종료 횟수와 비율 분모로 센다. 비율 분자와 공유 분모를 결과에 남기고 분모가 0이면 NULL, 그 외에는 소수점 여섯 자리로 반올림한다.

`Stage2GroupedPublication`은 등록 버전, 첫 적재 영수증, Silver 해시, 게시 대상과 계획을 승인에 결속한다. 승인 전에는 자료 행을 읽거나 계산·게시하지 않는다. 승인 후에는 검증된 Silver의 필요한 열만 읽고, 게시 직전 현재 권한과 영수증을 재검증한 뒤 LocalMartStore의 활성 매니페스트를 사용해 원자적으로 게시한다. 이 구현은 로컬 격리 마트이며 기존 운영 PostgreSQL Gold나 Slack Gateway에는 연결하지 않았다. LLM을 호출하지 않는다.

## 게임 원천 대조

외부 제공 SQL을 일회용 PostgreSQL 18.7에 적재해 `game_demo.play_sessions` → `dm_content_performance`를 시험했다. KST 시작일 + `game_mode` + `stage_id`별로 `COUNT(DISTINCT player_id)`, `COUNT(ended_at)`, 종료된 `SUCCESS` 비율과 `QUIT` 비율을 독립 SQL과 대조했다. 실제 표본은 12그룹·종료 합계 17건이며, 별도 종료 0건 그룹에서 두 비율 NULL을 확인했다. 예를 들어 11/02 `STORY`/`STORY_01`은 이용자 2, 종료 2, 성공률 0.500000, 중도 이탈률 0.500000이다. 진행 중인 플레이도 이용자 수에는 포함되지만 종료 분모에는 포함하지 않는다.

```bash
.venv/bin/python -m pytest -q tests/test_stage2_grouped_ratio.py tests/test_stage2_silver_grouped.py tests/test_stage2_grouped_publication.py
STAGE2_GAME_SOURCE_SQL=/absolute/path/game_source_tables-postgres.sql \
  .venv/bin/python -m pytest -q tests/test_stage2_game_grouped_ratio_e2e.py
```

게임의 원천 이름, 열, 카테고리는 시험 계획의 입력값일 뿐이다. 운영 반영, 스케줄링, NL·Slack 연결은 별도 범위다.
