# G3 로컬 Slack 준비

이 코드는 부모의 순수 `service.catalog / parse / validate / run` API를 사용한다. A는 `/mart <정확한 지표 명령>`, B는 `/mart`로 소스 → 지표 → 차원 → 일별 단위 → 기간 → 보기를 선택한다. source 또는 metric 변경 시 하위 선택은 해당 카탈로그 값으로 초기화한다. 게시된 지표만 표시하고 action_ratio에는 단일 action이 필요하다. 상대기간 A 입력은 부모 parse가 소스의 마지막 날짜로 해석하며 normalized query의 `relative_period`가 있으면 해석 기간을 표시한다.

현재 후보의 기준은 main `90e5c1e447e29ad2f46db71770df414569c47648` + 완료 G1/G2 제품 overlay다. 별도 overlay 커밋을 주장하지 않는다. G2 실제 원본 1067371 / dbt 4/24 / 별도 게시·회수 완료는 부모 제공 사실이며 이 Slack 작업에서 재실행하지 않는다.

## 사용자가 별도로 준비할 사항

1. 사용자 워크스페이스에 `slack/mart-local-manifest.yaml`로 로컬 앱을 만든다. Socket Mode와 Interactivity를 켜고 `/mart` 명령을 등록한다. 공개 HTTP 포트나 이벤트 구독은 필요 없다.
2. 봇 권한은 `commands`, `chat:write`, `files:write`다. PNG 업로드에는 `files:write`가 필요하다. 이 권한으로 워크스페이스에 설치하고 사용할 채널에 봇을 초대한다.
3. 앱 수준 토큰을 별도로 발급하고 `connections:write`를 부여한다. 이 권한은 봇 OAuth scope가 아니다. 봇 토큰과 앱 수준 토큰은 사용자가 로컬 비밀 저장소에 보관한다. 코드·보고서·메시지에 붙여 넣지 않는다. 이 라이브러리는 `.env`나 환경변수를 읽지 않는다.
4. 호출자가 허용 채널 **ID** 집합과 새 출력 디렉터리를 명시한다. 빈 allowlist는 모든 요청을 거부한다. 서비스는 부모가 준비한 로컬 읽기 전용 경로를 사용한다. 10초·1000행 제한은 부모 executor 책임이며 chart도 1000행 초과를 거부한다.

```python
from generalization.slack_menu import SlackController
from generalization.slack_app import create_bolt_app, start_socket_mode

controller = SlackController(service, allowed_channels=allowed_channel_ids,
                             output_dir=chart_directory)
app = create_bolt_app(controller, token=bot_token)
# 아래 호출만 실제 Socket 연결을 시작한다. 사용자 토큰이 필요한 별도 단계다.
start_socket_mode(app, app_token=socket_app_token)
```

`service`, 채널 ID, 디렉터리와 토큰은 호출자가 제공한다. 실행 예시는 자동으로 시작되지 않는다. Bolt와 matplotlib은 필요한 함수에서만 lazy import한다. `create_bolt_app`은 Socket Mode 전용으로 HTTP 서명 검증을 비활성화하므로 HTTP 수신 앱으로 사용하지 않는다. 앱 생성 시 토큰 인증 API를 호출하지 않는다. SDK 주입 client 검사는 실제 Slack 인증·업로드·Socket 연결 성공을 뜻하지 않는다.

메뉴 private_metadata는 질의를 담지 않는 무작위 서버 문맥 키다. 서버가 사용자·채널과 30분 유효기간을 확인하고, 서비스 validate 후 run 직전에도 현재 카탈로그와 일치 검사한다. 재시작되거나 오래된 메뉴는 다시 열어야 한다. 카탈로그가 Slack static_select 제한인 선택지 100개를 넘거나 필수 차원 값이 비면 메뉴를 거부한다. 출력은 허용 채널에 PNG를 업로드하고 호출자에게 ephemeral 요약·정의를 보낸다. 작업 디렉터리의 PNG는 호출자가 보존·정리한다.

차트는 day별 값 하나를 그린다. 요약의 마지막 원래 값은 Decimal을 float로 바꾸지 않는다. 그림 좌표만 float로 변환하며 정의에 이를 밝힌다. 버전·계약 버전·local·쿼리 해시와 실제 데이터 범위를 표시한다. renderer 직접 호출도 부모 서비스가 보강한 top-level `result.contract_version`을 전달한다. 빈 결과는 PNG 없이 실제 데이터 기간을 안내한다. 원문 예외나 SQL은 사용자에게 노출하지 않는다.

이 작업은 실제 Slack 토큰·앱·연결, G4 LLM, G6 클라우드를 준비하거나 검증하지 않는다. 세 소스 각각 두 지표의 실제 게시 데이터 → MetricFlow → Slack 결과 대조는 부모 통합 단계의 별도 근거가 필요하다.

## 전용 환경 오프라인 접점 확인

부모 설치 결과 `g3-runtime-result-002.json`의 전용 환경에서 slack-bolt 1.30.0 / slack-sdk 3.48.0 / matplotlib 3.11.2를 사용했다. 실제 Bolt의 요청별 client 재생성을 확인해 공개 `before_authorize` 훅에서 명시적 주입 client를 보존한다. 외부 API인 `auth_test`, `views_open`, `views_update`, `chat_postEphemeral`, `files_upload_v2` 메서드만 대역하고 Bolt의 dispatch·인증 middleware·handler를 실행했다. A/B 질의 연결, 위조 필터 거부, 실제 matplotlib PNG 한 장과 업로드 인자 연결을 확인했다. 실제 Slack 인증·업로드·Socket 연결 성공 근거는 아니다. 검사 캐시·PNG는 profile scratch를 사용하며 matplotlib 설정/폰트 캐시는 지정 `MPLCONFIGDIR`에 둔다.
