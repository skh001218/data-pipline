# Stage 2 공개 Slack 렌더러 정합성

#443 이후 제품 `Stage2CreateCard`와 `Stage2QueryCard`에는 모델 재연 필드가 없다. 별도 배포 후보의 게임 Stage 2 렌더러는 오래된 카드에서 이 필드를 읽고, 재질문과 결과의 Slack 알림·본문에도 재연 문구를 덧붙였다. `renderer.patch`는 Dec 09 renewal 후보의 렌더러에만 적용되는 작은 소스 패치다. 재연 모드는 구조화 운영 로그에 유지하고 공개 본문·fallback에서 제거한다. 생성 카드는 제품의 공개 필드를 사용한다. 권한, 릴리스 바인딩, 기존 동작 버튼, 스레드와 Slack 전송 확인은 변경하지 않는다.

- 입력 `gateway/elp_stage2.py` SHA-256: `178e2b8e156d87b9b765f6fee3428f34b7275860e341eb7d412bd98d50ecad21`
- 패치 결과 SHA-256: `c66f83389604f045149ab9a0673ef2153b7fa932054e3b1d29e15e4084860d32`

Dev는 제품 `main`과 패치가 적용된 렌더러를 **새 격리 결합 사본**에서 먼저 검증하고, 자체 배포 절차로 봉인한다. 배포 후보 원본이나 현재 Gateway에 바로 적용하지 않는다. 외부 승인 문서의 #426 범위나 사용 모델의 권한을 이 패치가 변경하지 않으며, 실제 모델을 사용하지 않았다면 녹화 안내 및 운영 기록에 사실대로 적는다.

```sh
STAGE2_PUBLIC_BASE=/path/to/copied/gateway/elp_stage2.py \
  python -m pytest -q tests/test_stage2_public_gateway_renderer.py
```

위 시험은 임시 경로에만 패치를 적용한 후 Slack 전송을 더블로 검사한다. Slack, 실제 모델 및 운영 DB는 호출하지 않는다. 과거 #426 고정 하네스와 이 수정은 서로 다른 입력 해시를 사용한다.
