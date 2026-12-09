# 2단계 최소 범용 시연 — 서비스 인계와 수락 기준

기준: 기획 v21.14 및 DB 탐색기 v3.5. 범위는 등록된 PostgreSQL 테이블 하나의 일별 합계 마트 하나와 등록 지표 조회 한 건이다. `DATE`는 그대로 사용하고, `TIMESTAMPTZ`는 명시한 IANA 시간대의 날짜로 집계한다. 측정값은 정수/`NUMERIC`이며, 선택적으로 서버가 허용한 문자열 열 하나의 실제 관측값과 정확히 일치하는 행만 더한다. 지속 CDC나 10분 갱신, I1 마감, AC-R09, 기존 Retail 자원은 대상이 아니다.

## 서비스 경계

- 원천 테이블과 시연용 행은 사용자가 준비한다. 연결 역할에는 해당 원천의 사용 및 읽기만 허용한다. Gateway나 모델이 운영 DB 또는 마트 DB에 쓰는 경로는 없다.
- DB 탐색기 수집 서비스는 등록 버전과 검증된 첫 적재 결과를 연결한다. 등록 성공 상태나 최근 검증 시간만으로 특정 Bronze·Silver 산출물을 추정하지 않는다. 최소 범위는 최초 버전에 대한 전체 스냅샷 한 번이다.
- 모델은 허용된 스키마 메타데이터와 자연어 요청을 보고 초안을 제안한다. 행이나 실행 결과를 모델에 반환하지 않는다. 게시 대상과 권한은 서비스 설정이 정하며, 모델이나 Slack 텍스트에서는 받지 않는다.
- 게시 도구는 서버가 검증한 사용자·채널·스레드, 확인한 초안, 등록 소스 버전, Silver 입력 및 서버가 허용한 유일한 `gold_<source>`를 승인에 결속한다. 실행 직전에 다시 검증한다. 쓰기 역할은 이 소스의 전용 게시 계약에만 필요하며 전역 쓰기나 기존 Retail 역할을 공유하지 않는다.
- 게시 커밋과 지표 등록본은 `version`, `ref`, 체크섬이 같아야 한다. [보기]의 발행 및 소비 양쪽에서 확인한다. 조회는 확인된 게시본만 읽고, 도구가 Slack에 결과를 보낸다. 모델 응답에는 상태만 돌아간다.

## 격리 시험에서 남길 증거

| 검증 | 통과 조건 |
|---|---|
| 등록과 첫 적재 | 사용자 소스 테이블에서 읽은 행이 검증된 Bronze·Silver와 일치하고 동일 등록 버전으로 추적된다. |
| 설계 | 서로 다른 테이블/열 이름의 표본이 같은 도구 경로를 통과한다. 승인 전 게시·조회 실행 호출 수는 0이다. |
| 승인 | 다른 소스·게시 대상·사용자·채널·스레드, 만료 또는 변경된 소스 버전이 게시기를 호출하지 못한다. |
| 게시와 등록 | 서비스가 게시한 버전과 지표 등록본의 버전·ref·체크섬이 일치한다. |
| 조회 | [보기] 전에 행을 읽지 않고, 게시본 변경/등록 불일치 시에도 읽지 않는다. Slack의 수치가 원천 독립 SQL과 게시본에 대해 각각 일치하며 모델 페이로드의 결과 행은 0이다. |

## 실제 환경 진행 전

데브가 Gateway·Compose 연결과 운영 전용 권한 프로비저닝을 소유한다. 위 인터페이스의 격리 결과와 정확한 후보 커밋을 전달받은 뒤 유휴·권한·롤백 절차와 실제 시험 범위(기존 시험 사용자, `#data-report`, 1회)를 확인한다. 1단계 전용 라우팅, 허용 사용자 파일, Silver 경로, 게시 역할과 스키마를 재사용하지 않는다.

`nl_mart.stage2_service.Stage2Service`는 릴리스가 선택한 한 소스와 마트·지표에 연결한다. `registry_gate`를 써서 실제 Slack 워크스페이스와 사용자 권한을 확인한 뒤, 검증된 이벤트에서 `PublicationContext` 또는 `SlackQueryContext`를 구성한다. DESIGN의 `start_design` → `follow_design` → `prepare_create`에서 만들어진 카드 토큰은 [만들기]의 `create`에 전달한다. 조회는 `start_query`로 생성한 카드의 지표와 양 끝 날짜(포함)를 보여주고 [보기]에서 `view`를 호출한다. 모델에 노출하는 응답은 `DesignTurn.model_output()` 또는 처리 상태로만 제한한다. 카드·토큰·결과 행은 서비스와 Slack 전송기 사이에서만 전달한다.

`db_explorer.SourceJobs`의 `read_first_load_receipt()`는 등록 버전·정확한 테이블·Silver 체크섬과 검증한 수집 건수를 제공한다. 수집 및 게시 서비스가 같은 등록 저장소와 읽을 수 있는 첫 적재 디렉터리를 사용해야 한다. 새 소스의 스키마와 관리 테이블은 데브가 별도로 준비한다. 런타임은 프로비저닝에 쓴 계정이 아니라, `create_stage2_gold_store()`가 요구하는 최소 범위의 읽기·쓰기 역할을 게시 서비스에만 연결한다. Gateway에 임의 SQL을 실행할 포트나 운영 연결 정보를 모델에 노출하지 않는다.

구독 모델 검증이 불가능하고 승인된 초안 재연을 사용할 경우, 실제 모델 해석이 검증되지 않았다는 점을 운영 감사 기록과 별도 시연 안내에 남긴다. 재연 여부는 Slack 재질문·승인·조회 카드, 결과와 알림 문구에 표시하지 않는다. 실제 게시·조회 검증과 모델 해석 검증은 따로 기록하고, 단계 결과는 개발·격리 시험·실제 환경으로 구분한다.

## 검증 기록

- 격리 PostgreSQL 18.7, Iceberg Bronze, SQLite Silver, PostgreSQL Gold와 가짜 Slack 전송기로 `shipping.parcel_tally`(정수)와 `billing.credit_ledger`(고정밀 NUMERIC)를 시험했다. 실제 등록 마법사부터 자연어 요청/초안 응답 재연, 검토·승인, 게시·지표 등록, [보기]까지 각 1회 연결했다. 독립 원천 SQL의 일별 집계는 각 Gold 게시본 및 같은 범위의 Slack 전송 행과 일치했다. 승인 전 Silver 실행과 [보기] 전 결과 읽기, 모델 페이로드의 원천/결과값 전송은 모두 0이었다.
- 관련 회귀와 종단 시험 714건이 통과했다. 기존 dbt `test_declares_minimal_fact_checks_and_create_only_materialization`의 `replace` 정규식 실패는 변경 전 `2d2dc9c`에서도 재현했으며, 이 시연에서 dbt 경로는 변경하지 않았다.
- 실제 `#data-report`, 운영 데이터와 구독 모델 검증은 아직 수행하지 않았다. 운영 입력은 사용자가 적재하며, 데브가 게시 서비스를 연결하고 권한을 준비한다.

## 이번 시연: 일별 완료 결제액

- 운영 준비값: `game_demo.purchases` / `purchase_id` / `purchased_at` / `Asia/Seoul` / `paid_amount` / `payment_status = 'COMPLETED'` / `dm_daily_payment` / 게시 대상 `gold_<source_id>`. 조회 범위 `2026-11-01`~`2026-11-10`(양 끝 포함). 나머지 게임 테이블은 이 마트에 등록하거나 조인하지 않는다.
- `Stage2Service` 생성 시 `timezone`, `filter_column`, 기본 `filter_value`를 운영 설정으로 전달한다. `prepare_create` 승인 카드에는 `timezone`, `filter_column`, `filter_value`, `filter_choices`를 사람에게만 표시한다. `filter_choices`는 검증된 Silver에서 읽은 한 열의 제한된 고유값 목록이다. Slack에서 링크·멘션 등을 해석하지 않는 일반 텍스트로 표시한다. 목록 선택 이벤트는 사람의 인증된 요청으로 받아 `prepare_create(..., selected_filter_value=...)`로 새 카드를 발행한다. 선택이 바뀌면 이전 토큰으로 게시하지 못한다. 모델은 목록이나 선택값을 도구에서 받지 않는다.
- 독립 정답 SQL: `SELECT (purchased_at AT TIME ZONE 'Asia/Seoul')::date AS day, SUM(paid_amount) FROM game_demo.purchases WHERE payment_status = 'COMPLETED' GROUP BY 1 ORDER BY 1;`. 취소·환불은 제외하고, 합계는 47,300이다.
- 제공 원본을 재현하려면 격리 테스트 환경에서 `STAGE2_GAME_SOURCE_SQL=/absolute/path/game_source_tables-postgres.sql .venv/bin/python -m pytest -q tests/test_stage2_game_source_e2e.py`를 사용한다. 이 SQL을 운영 DB에 쓰는 주체는 사용자이며, 시연 시험 코드는 운영 DB에 연결하지 않는다.
- 격리 PostgreSQL 18.7에서 제공 SQL의 원천 정답 시험과 등록 → Bronze/Silver → 승인 → Gold/등록 → [보기] 종단 시험이 통과했다. 일별 값은 11/01 6,600, 11/02 11,000, 11/03 2,200, 11/08 5,500, 11/09 11,000, 11/10 11,000으로 원천 독립 SQL·Gold·격리 Slack 전송값이 모두 같았다. 기존 714건을 포함해 관련 회귀 795건이 통과했다.

## 후속 범용 일별 카운트

- `Stage2Measure(name, "count")`는 행 전체를 세며 열을 받지 않는다(`COUNT(*)`). `Stage2Measure(name, "count_distinct", column)`은 등록되고 승인된 열에서 날짜별 `NULL`을 빼고 중복을 제거한다. `COUNT(DISTINCT)`는 날짜별 원래 행에서 계산하며 다른 날짜의 값과 더해 기간 순 사용자를 만들지 않는다.
- 카드에 이름·방식·실행 열을 표시하도록 `Stage2CreateCard.measures`를 제공한다. 승인된 열만 검증된 Silver에서 읽고, Gold에는 날짜별 카운트만 저장한다. 모델에는 실제 식별자와 집계 결과를 보내지 않는다.
- 카운트용 신규 Gold의 `measure_names`는 `Stage2Service`의 측정값과 순서가 같아야 한다. 기존 SUM 스키마를 변경하거나 자동 이관하지 않는다. 같은 기존 `gold_<source_id>`에 카운트 계약으로 재프로비저닝하지 않는다. 합계와 결제자 수는 이 수락 시험에서 별도의 격리 게시 대상으로 검증한다. 운영 후보 #426은 이 기능으로 자동 교체하지 않는다.
