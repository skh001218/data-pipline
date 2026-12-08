# Data-Pipline 사용자 흐름 시연 영상 제작 지침 (Codex용)

> 목적: **5분 안에** "이용자가 웹에서 DB를 연결하고, Slack에서 자연어로 마트를 만들고 조회한 뒤, 웹에서 게시된 마트를 확인하는" 흐름을 보여 주는 MP4 영상을 만든다.
> 대상 저장소: <https://github.com/skh001218/data-pipline> (main). 정본 기획: [`docs/plan.md`](../plan.md) v22 §1.
> 이 문서는 다른 기기의 Codex가 저장소만 보고 작업할 수 있도록 쓴 자급 문서다.

## 1. 먼저 알아 둘 한계 (반드시 지킬 것)

| 한계 | 이유 | 영상에서의 처리 |
|---|---|---|
| 실제 운영 서비스·실제 Slack에 접속하지 않는다 | 운영 서비스는 다른 컴퓨터(WSL)에 있고, Slack·메일·Cloudflare 인증이 필요하다. 비밀값을 Codex에 주지 않는다 | **재현 영상**으로 만든다. 웹은 저장소의 실제 화면 코드(`db_explorer/web/`)를 가짜 API로 띄워 녹화하고, Slack은 Slack 모양의 재현 화면으로 만든다 |
| 실제 도메인·이메일·DB 비밀번호·Slack ID를 쓰지 않는다 | 보안 | `admin@example.invalid`, `reader@example.invalid`, `explorer.example.invalid`처럼 예시 값을 쓴다. 비밀번호 칸은 `••••••••`로만 보인다 |
| 구현되지 않은 기능을 된 것처럼 보이지 않는다 | 정직성 | §4의 장면과 값만 쓴다. 새 기능·새 버튼·새 숫자를 만들지 않는다 |
| 영상 끝에 재현 영상임을 밝힌다 | 정직성 | 마지막 카드에 "저장소의 실제 화면 코드와 검증된 예제 값으로 재현한 시연입니다" 표시 |

Codex 실행 환경에 Docker가 없을 수 있다. **Docker 없이** 되는 방법(§3)을 기본으로 한다.

## 2. 결과물

| 결과물 | 위치 | 조건 |
|---|---|---|
| 영상 | `demo/video/out/data-pipline-user-flow.mp4` (Git에 올리지 않음, `.gitignore`) | 1920×1080, 30fps, H.264, **4분 30초 이상 5분 00초 이하**, 한국어 자막(화면 하단 고정 자막) |
| 제작 스크립트 | `demo/video/` | 아래 명령 한 번으로 처음부터 다시 만들 수 있어야 한다 |
| 장면 대본 | `demo/video/script.md` | §4를 장면별 화면·자막·시간으로 확정한 것 |

다시 만들기 명령(예):

```bash
uv sync --locked --no-install-project --extra slack-charts   # 차트 렌더러 의존성
uv run --no-sync python -m playwright install chromium
uv run --no-sync python demo/video/build.py                  # 장면 녹화 → 이어 붙이기 → 자막
```

음성 해설은 선택이다. 넣지 않으면 자막과 화면 강조(커서 이동, 클릭 표시)만으로 이해되게 한다.

## 3. 만드는 방법

### 3.1 웹 장면 — 실제 화면 코드 + 가짜 API

1. `db_explorer/web/`의 정적 파일(`index.html`, `auth.js`, `explorer.js`, `marts.js`, `operational.js` 등)을 그대로 쓴다. **화면 코드를 고치지 않는다.**
2. Playwright(Chromium, 1920×1080, `record_video_dir`)로 열고, `page.route("**/api/**", …)`로 API 응답을 가로채 §4의 고정 JSON을 돌려준다.
3. 응답 형식은 저장소의 브라우저 검증 스크립트를 참고해 실제 형식과 맞춘다:
   - 로그인·관리자: `db_explorer/verify_auth.py`
   - 이용자 연결 추가: `db_explorer/verify_user_connections_browser.py`
   - 마트 개요·데이터·계보: `db_explorer/verify_country_browser.py`, `db_explorer/verify_lineage_pane.py`
   - 엔드포인트 이름: `src/db_explorer/admission.py`, `src/db_explorer/http_auth.py`
4. 사람이 쓰는 것처럼 보이도록 입력은 `type(..., delay=60)`, 클릭 전 0.5초 멈춤, 클릭 위치에 원형 강조를 넣는다.

### 3.2 Slack 장면 — Slack 모양의 재현 화면

1. `demo/video/slack_mock/`에 HTML 한 장을 만든다. 왼쪽 채널 목록(`#data-report`), 가운데 스레드, 봇 이름 `Data-Pipline`. 실제 Slack 로고는 쓰지 않는다.
2. 카드 문구와 순서는 [`docs/stage2-slack-query-presentation.md`](../stage2-slack-query-presentation.md)의 결과 구성(질문 해석 → 요약 → 차트 → 작은 표 → 데이터 기준 시각)을 따른다. **모델 이름, 구독, 재연, 미검증, 해시, receipt 같은 내부 정보는 화면에 넣지 않는다.**
3. 차트 PNG는 저장소의 렌더러 `src/nl_mart/query_chart_png.py`로 §4.3의 값을 넣어 직접 만든다(사용법은 `tests/test_query_chart_png.py` 참고). 손으로 그린 차트를 쓰지 않는다.
4. 메시지가 하나씩 나타나고, 버튼(`[만들기]`, `[보기]`)을 누르는 장면은 Playwright로 녹화한다.

### 3.3 이어 붙이기

`ffmpeg`로 장면 영상을 순서대로 붙이고, 장면 사이에 0.5초 페이드, 하단 자막(`drawtext` 또는 ASS 자막)을 넣는다. 한글 폰트는 Noto Sans CJK KR을 쓴다.

## 4. 장면 구성 (합계 약 4분 50초)

### 4.1 장면표

| # | 시간 | 화면 | 보여 줄 동작 | 자막 |
|---|---|---|---|---|
| 0 | 0:00–0:15 | 제목 카드 | "Data-Pipline — 내 DB를 연결하면 Slack 자연어로 데이터 마트를 만들고 조회합니다" | (제목 그대로) |
| 1 | 0:15–0:45 | 웹 · 관리자 | 관리자(`admin@example.invalid`)가 인증 번호로 로그인 → **이용자 관리**에서 `reader@example.invalid` 추가 → 목록에 "사용 중" | "관리자는 서비스 제공자입니다. 서비스를 쓸 이용자 이메일만 등록합니다." |
| 2 | 0:45–1:10 | 웹 · 이용자 로그인 | 이메일 입력 → [인증 번호 받기] → 6자리 입력(`••••••`로 가림) → "연결된 세션" 화면 | "이용자는 이메일로 받은 인증 번호로 로그인합니다." |
| 3 | 1:10–2:00 | 웹 · DB 연결 추가 | [운영 DB] 탭 → 연결 추가 → 호스트 `ops-db.example.invalid`, 포트 `5432`, DB `shop_ops`, TLS 선택 → **[접속 주소 확인]**(확인된 주소 표시) → 이 주소로 계속 → 계정 `explorer_reader`, 비밀번호 `••••••••` → 연결 등록 → "읽기 전용 계정 확인됨" | "내 DB는 내가 연결합니다. 읽기 전용 계정만 받고, 쓰기 권한 계정은 거부합니다." |
| 4 | 2:00–2:25 | 웹 · 운영 DB 탐색 | 왼쪽에 `game_demo.players`, `play_sessions`, `purchases` → `purchases` 클릭 → 데이터 몇 행 | "연결한 DB의 테이블과 데이터를 바로 볼 수 있습니다." |
| 5 | 2:25–3:25 | Slack · 마트 만들기 | ① 이용자: "`@Data-Pipline 게임의 날짜별 완료 결제액 마트를 만들어 줘`" ② 봇 재질문: "결제 시각은 한국 시간(Asia/Seoul) 날짜로 나눌까요? 완료(COMPLETED) 결제만 셀까요? 계산 예시: 11/01 = 6,600" ③ 이용자: "응, 맞아" ④ 승인 카드: 원천 `game_demo.purchases`, 기준 `purchased_at`(Asia/Seoul 날짜), 지표 `SUM(paid_amount)`, 필터 `payment_status = COMPLETED`, 버튼 **[만들기] [취소]** ⑤ [만들기] 클릭 ⑥ "마트를 게시했어요: `dm_daily_payment` v1" | "Slack에 말로 요청하면 마트를 설계하고, 헷갈리는 정의는 되묻습니다. 사람이 [만들기]를 눌러야 만들어집니다." |
| 6 | 3:25–4:15 | Slack · 조회와 차트 | ① "11월 1일부터 10일까지 일별 완료 결제액 보여줘" → 확인 카드 [보기] → 결과: 질문 해석, 요약("합계 47,300원, 가장 큰 날 11/02·11/09·11/10 11,000원"), **꺾은선**, 작은 표 ② "모드별 플레이 수 막대로" → **막대** ③ "날짜별 모드별 플레이 수 히트맵으로" → **히트맵** | "결과는 차트와 요약으로 받습니다. 날짜, 범주, 날짜×범주 기준과 꺾은선·막대·히트맵을 고를 수 있습니다." |
| 7 | 4:15–4:40 | 웹 · 게시된 마트 확인 | 전문가 모드 → [데이터 마트 DB] → `dm_daily_payment` → 개요(v1, 6행) → 데이터 → 계보(원천 → Gold) → 생성 SQL | "게시된 마트는 웹에서 데이터, 계보, 생성 SQL까지 확인합니다." |
| 8 | 4:40–4:50 | 마무리 카드 | 흐름 요약 4칸(이용자 등록 → DB 연결 → Slack 요청·승인 → 조회·확인) + 작은 글씨 "저장소의 실제 화면 코드와 검증된 예제 값으로 재현한 시연입니다" + 저장소 주소 | — |

> 장면 7 참고: 실제 서비스에서 게시 마트의 데이터 미리보기는 지금 국가별 일 매출 마트(`country_daily_sales`)에서 검증됐다(#444). 영상은 같은 화면 구조로 게임 마트를 보여 주는 재현이며, 마무리 카드의 재현 문구로 이를 밝힌다.

### 4.2 웹 고정 값

| 항목 | 값 |
|---|---|
| 운영 DB 테이블 | `game_demo.players`(6행), `game_demo.play_sessions`(18행), `game_demo.purchases`(10행) |
| 게시 마트 | `dm_daily_payment` v1, 6행, 열 `purchase_date`, `total_paid_amount` |
| 마트 데이터 | 아래 4.3 ①과 같다 |
| 생성 SQL(표시용) | `SELECT (purchased_at AT TIME ZONE 'Asia/Seoul')::date AS purchase_date, SUM(paid_amount) AS total_paid_amount FROM silver.purchases WHERE payment_status = 'COMPLETED' GROUP BY 1 ORDER BY 1` |

### 4.3 Slack 고정 값 (게임 예제, 독립 SQL로 검증된 값)

① 일별 완료 결제액(원, KST) — 합계 **47,300**

| 날짜 | 11/01 | 11/02 | 11/03 | 11/08 | 11/09 | 11/10 |
|---|---|---|---|---|---|---|
| 결제액 | 6,600 | 11,000 | 2,200 | 5,500 | 11,000 | 11,000 |

② 날짜별 모드별 플레이 수(건) — 막대는 모드별 합계(STORY 12, RANKED 3, RAID 3), 히트맵은 아래 표 그대로

| 날짜 | STORY | RANKED | RAID |
|---|---|---|---|
| 11/01 | 3 | 0 | 0 |
| 11/02 | 4 | 0 | 0 |
| 11/03 | 3 | 0 | 0 |
| 11/08 | 0 | 2 | 0 |
| 11/09 | 1 | 0 | 1 |
| 11/10 | 1 | 1 | 2 |

히트맵에서 0인 칸은 "—"로 표시한다(플레이 기록 없음). 데이터 기준 시각은 `2026-11-10 21:30 KST`(데이터 마지막 관측)로 표시한다.

## 5. 완료 확인 (Codex가 스스로 점검)

- [ ] 영상 길이 4:30~5:00, 1920×1080, 장면 0~8이 순서대로 있다
- [ ] 화면에 실제 도메인·실제 이메일·비밀번호 원문·인증 번호 원문·Slack ID가 없다(`example.invalid`만)
- [ ] Slack 카드에 "구독, 모델, 재연, 미검증, 해시, receipt"가 없다
- [ ] 차트는 `query_chart_png.py`로 만들었고 숫자가 §4.3과 같다(합계 47,300)
- [ ] 웹 장면은 `db_explorer/web/` 원본 파일을 고치지 않고 녹화했다
- [ ] 마지막 카드에 재현 영상이라는 문구가 있다
- [ ] `demo/video/build.py` 한 번으로 다시 만들어진다

## 6. 저장소에 올릴 때

- 브랜치 `demo/user-flow-video`에 `demo/video/` 스크립트·대본·Slack 재현 HTML만 커밋한다. MP4와 중간 녹화 파일은 커밋하지 않는다.
- PR 제목과 본문은 한국어로 쓴다. 본문에 영상 길이, 장면 목록, §5 점검 결과를 적는다.
