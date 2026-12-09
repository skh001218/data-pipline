# Stage 2 구매 상품 유형 차트

신규 게시에는 [승인 시점 생성 방식](../stage2-create-on-approve/README.md)의 Gold 바인딩과 권한 SQL을 사용한다. 아래 골드 전용 3표 설치는 #455 호환 후보를 재현할 때만 해당한다. 두 Gateway 렌더러 패치와 영상 문구는 그대로 사용한다.

이 소스 패치는 Dec09 renewal Gateway의 `gateway/elp_stage2.py` 사본에 적용한다. 먼저 #452의 `renderer.patch`를 적용한 정확한 파일이 필요하다. 이 패치의 범위는 Slack이며, #453 웹 카탈로그의 기존 레이아웃과 범주 마트 목록은 별도 작업이다.

## 사본에서 검증

제품 저장소 루트에서 `STAGE2_PUBLIC_BASE`에는 Dev의 Dec09 renewal 봉인 원본 파일을, `STAGE2_CHART_FONT`에는 검증에 사용할 로컬 Noto Sans CJK KR 폰트 파일을 지정한다. 제품 체크아웃에는 범주형 Stage2 서비스와 Gold 계약이 있어야 하며 테스트 환경에는 `slack-charts` 의존성이 필요하다.

```sh
(
  set -eu
  repo="$PWD"
  : "${STAGE2_PUBLIC_BASE:?Set this to the Dec09 sealed elp_stage2.py}"
  : "${STAGE2_CHART_FONT:?Set this to a local Noto Sans CJK KR font}"
  scratch="$(mktemp -d)"
  mkdir -p "$scratch/gateway"
  file="$scratch/gateway/elp_stage2.py"
  cp "$STAGE2_PUBLIC_BASE" "$file"
  chmod u+w "$file"
  printf '%s  %s\n' 178e2b8e156d87b9b765f6fee3428f34b7275860e341eb7d412bd98d50ecad21 "$file" | sha256sum -c -
  (
    cd "$scratch"
    git apply --check "$repo/examples/stage2-public-slack/renderer.patch"
    git apply "$repo/examples/stage2-public-slack/renderer.patch"
  )
  printf '%s  %s\n' c66f83389604f045149ab9a0673ef2153b7fa932054e3b1d29e15e4084860d32 "$file" | sha256sum -c -
  (
    cd "$scratch"
    git apply --check "$repo/examples/stage2-category-charts/renderer-charts.patch"
    git apply "$repo/examples/stage2-category-charts/renderer-charts.patch"
  )
  printf '%s  %s\n' 3c1dd817f42815e9372c2303373fe04bb7aa4e4c293ffa88a55fc4df1c432bea "$file" | sha256sum -c -
  export STAGE2_PUBLIC_BASE STAGE2_CHART_FONT
  python -m pytest -q tests/test_stage2_chart_gateway_delivery.py tests/test_stage2_public_gateway_renderer.py
)
```

테스트는 각각 임시 디렉터리에 원본을 복사한다. 봉인 원본에 대한 두 번째 패치의 적용 실패, #452 뒤의 적용 성공, 클릭 전 데이터 행 조회 차단, 실제 렌더러의 네 가지 PNG 바이트와 같은 스레드의 Slack payload를 확인한다. 소스 읽기와 Gold는 테스트 포트를, 모델은 재연 어댑터를, Slack은 전송 더블을 사용한다.

## 새 격리 후보 설치

1. 운영자는 새 후보의 source v1 승인 범위에서 같은 `game_demo.purchases` 스냅샷과 `product_type` 허용 여부를 확인한다. 승인된 정의는 `purchased_at`의 `Asia/Seoul` 일자와 `product_type`별 `SUM(paid_amount)`, 고정 조건은 `payment_status = COMPLETED`다. 마트는 `dm_daily_payment_by_product_type`, 지표는 `dm_daily_payment_by_product_type.total`이다.
2. 운영자가 별도로 `provision_stage2_gold_store(..., category_column="product_type")`를 실행해 위 마트와 지표를 새로 등록한다. 같은 `gold_<source_id>` 스키마에 `stage2_category_state`, `stage2_category_versions`, `stage2_category_daily`가 생긴다. 범주 전용 역할은 이 세 테이블에만 필요한 권한을 받는다. 기존 `stage2_state`, `stage2_versions`, `stage2_daily`와 `dm_daily_payment`의 등록·릴리스는 그대로 보존한다. 런타임 `open_gold(enrollment, *, target, metric_id, category_column)`는 전달받은 새 대상·지표·범주를 검증하고 같은 `category_column`을 `create_stage2_gold_store`에 전달한다. 기존 테이블이나 기존 릴리스로 대체 경로를 두지 않는다. [만들기] 승인 이후 새 범주 마트에만 게시한다.
3. 새 후보의 권한 문서가 해시로 결속하는 registry에 기존 앱·워크스페이스·채널·사용자 값과 함께 아래 두 키를 추가한다. 실제 폰트의 절대경로를 설치자가 지정하고 새 후보에 읽기 전용으로 제공한다. 심볼릭 링크를 거치지 않는 경로와 한글을 지원하는 Noto 폰트가 필요하다. 두 키가 모두 없으면 기존 일별 경로가 선택되며, 일부만 있거나 지원되지 않는 범주나 폰트면 시작이 실패한다. 새 registry와 Gold 바인딩의 경로 및 SHA-256은 기존 권한 양식으로 새 후보에 결속한다. 기존 릴리스나 권한 파일에 덮어쓰지 않는다.

   ```json
   {
     "category_column": "product_type",
     "chart_font": "/path/to/local/NotoSansCJKkr-Regular.otf"
   }
   ```

4. 운영자는 배포 승인 전에 해당 설치의 인증된 Slack 봇 클라이언트와 채널 접근, 그리고 SDK의 `files:write` 권한을 별도로 확인한다. 실제 SDK의 `files:write` 프로비저닝과 실 Slack 전송은 미검증이다. 패치는 기존 인증된 클라이언트로 결과 본문과 PNG를 원래 스레드에 전송한다. 본문 이후 파일 완료가 실패하면 이미 전송된 본문은 남을 수 있으며 같은 [보기] 동작을 자동 재시도하지 않는다. [Slack SDK 파일 업로드 문서](https://docs.slack.dev/tools/python-slack-sdk/web/#uploading-files)
