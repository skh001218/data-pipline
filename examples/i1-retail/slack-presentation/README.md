# Slack 버튼 카드의 네이티브 표

마트 초안과 승인 카드의 설계 또는 표본, 버튼형 재질문의 선택지를 Slack 기본 표로 표현하는 소스 패치다. 기존 버튼 식별자와 값을 유지하고, Slack 응답에서 표·버튼·게시 위치가 일치하지 않으면 클릭을 연결하지 않는다. 앞선 마트 초안 표 변경을 포함하므로 그 패치를 별도로 적용하지 않는다.

검토용으로 별도 복사한 Data-Pipline 릴리스 소스의 루트에서만 아래 명령을 실행한다. 이 저장소의 루트나 공유 Hermes 설치에는 적용하지 않는다. 이 디렉터리의 절대 경로를 `OVERLAY`에 지정한다. 기준 4개 파일이 다른 릴리스에는 적용하지 않는다.

```sh
sha256sum -c "$OVERLAY/upstream.sha256"
git apply --check "$OVERLAY/slack-button-table-parity.patch"
git apply "$OVERLAY/slack-button-table-parity.patch"
sha256sum -c "$OVERLAY/expected.sha256"
git apply --reverse --check "$OVERLAY/slack-button-table-parity.patch"
```

격리 릴리스 사본에서 SDK 대역을 사용한 초안·승인 카드 7건, 재질문 4건, 조회 카드 9건과 디스패치 회귀 6건을 확인했다. 게시 결과가 불확실한 경우 중복 게시나 클릭 연결 성공으로 처리하지 않았다. 이전 복합 후보에서 발견한 카탈로그 단언 실패 두 건은 이 패치가 없는 대조군에서도 재현됐으며, 이 변경에 포함되지 않는다.

승인 카드 표시는 승인 오케스트레이션 또는 운영 게시를 활성화하지 않는다. 실제 Slack 클릭과 국가별 일 매출의 승인·생성 흐름은 검증 범위 밖이다.
