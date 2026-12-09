# Stage 2 설계 답변 검토용 오버레이

ALF-POSTDEMO-20261209-l · P1-5 · main `15735c4`

설계 계산 예시가 올라온 Slack 스레드에 `네, 맞아요` 또는 `Yes, that's correct`처럼 답할 수 있다. 같은 스레드에서 Data-Pipline을 멘션해도 응답이 이어진다. 선택지가 하나의 질문에 속하면 표시된 선택지 값을 그대로 입력할 수 있다. 질문이 여러 개면 현재 질문 키와 각 허용 값이 모두 들어 있는 JSON으로 답한다. 기존 `stage2 answer {"example_calculation":"confirm"}` 명령도 사용할 수 있다.

`네`, `yes`, 의문문, 부정문, 잘못된 JSON과 둥근 큰따옴표 입력에는 같은 스레드에서 한국어로 답변 방법과 곧은 큰따옴표를 쓴 예시를 안내한다. 안내를 받은 뒤 같은 질문에 다시 답할 수 있다. 유효한 답변은 [만들기] 카드를 준비하며 게시는 기존 [만들기] 클릭으로 승인한다.

## 패치 순서

Dec09 renewal의 봉인 런타임 사본에 [#452](../stage2-public-slack/renderer.patch), [#455](../stage2-category-charts/renderer-charts.patch), [P1-5](natural-answers.patch) 순으로 적용한다. P1-5의 입력 해시는 #455 적용 직후 Stage 2 파일과 Dec09 봉인본의 multiplex 파일 기준이다. 아래 절차는 두 Gateway 파일을 임시 디렉터리에 복사하며 Git 인덱스나 저장소를 생성하지 않는다. Python 모듈은 main 소스의 `src/nl_mart/stage2_answer_text.py`에서 가져온다.

다른 오버레이도 `gateway/elp_multiplex.py`를 변경하는 경우, 리드가 각 패치를 해당 기준에서 검증한 다음 합성한다. 합성본은 명시적 Stage 2 명령 → 대기 중인 Stage 2 질문의 같은 스레드 답변 → Retail의 기존 분기 → 일반 메시지 순서를 유지해야 한다. `expected.sha256`의 multiplex 해시는 P1-5 단독 결과를 검증한다.

```sh
(
  set -eu
  : "${STAGE2_NATURAL_RUNTIME:?Set this to the Dec09 sealed runtime directory}"
  product="$PWD"
  overlay="$product/examples/stage2-natural-answers"
  scratch="$(mktemp -d)"
  mkdir -p "$scratch/gateway"
  for file in elp_stage2.py elp_multiplex.py; do
    cp "$STAGE2_NATURAL_RUNTIME/repo/gateway/$file" "$scratch/gateway/$file"
    chmod u+w "$scratch/gateway/$file"
  done
  cd "$scratch"
  printf '%s  %s\n' 178e2b8e156d87b9b765f6fee3428f34b7275860e341eb7d412bd98d50ecad21 gateway/elp_stage2.py | sha256sum -c -
  git apply "$product/examples/stage2-public-slack/renderer.patch"
  printf '%s  %s\n' c66f83389604f045149ab9a0673ef2153b7fa932054e3b1d29e15e4084860d32 gateway/elp_stage2.py | sha256sum -c -
  git apply "$product/examples/stage2-category-charts/renderer-charts.patch"
  sha256sum -c "$overlay/upstream.sha256"
  git apply --check "$overlay/natural-answers.patch"
  git apply "$overlay/natural-answers.patch"
  sha256sum -c "$overlay/expected.sha256"
  git apply --reverse --check "$overlay/natural-answers.patch"
)
```

## 오프라인 테스트

제품 저장소 루트에서 Python 3.13, 프로젝트의 dev 및 `slack-charts` 의존성, `git apply`를 사용한다. `STAGE2_NATURAL_RUNTIME`에 `sealed-date-only/runtime`의 절대 경로를 지정한다. 테스트는 그 아래 `repo/gateway` 원본과 `fonts/NotoSansCJKkr-Regular.otf`를 읽는다. Slack 인증 정보, PostgreSQL, 모델 API가 필요 없다.

```sh
export STAGE2_NATURAL_RUNTIME=/absolute/path/to/sealed-date-only/runtime
export STAGE2_PUBLIC_BASE="$STAGE2_NATURAL_RUNTIME/repo/gateway/elp_stage2.py"
export STAGE2_CHART_FONT="$STAGE2_NATURAL_RUNTIME/fonts/NotoSansCJKkr-Regular.otf"
PYTHONDONTWRITEBYTECODE=1 python -m pytest -p no:cacheprovider -q \
  tests/test_stage2_natural_answers.py \
  tests/test_stage2_public_gateway_renderer.py \
  tests/test_stage2_chart_gateway_delivery.py \
  tests/test_nl_mart_stage2_design_boundary.py
```

P1-5 테스트에는 `STAGE2_NATURAL_RUNTIME`만 필요하다. 나머지 두 환경 변수는 기존 렌더러 회귀 테스트용이다. P1-5 테스트는 격리된 사본에서 패치를 적용한 뒤 실제 Slack Gateway 이벤트 핸들러와 실제 Stage 2 설계 및 카드 경로를 실행한다. Slack 전송, 등록 스냅샷, Gold, 모델은 테스트용 포트로 제공한다.
