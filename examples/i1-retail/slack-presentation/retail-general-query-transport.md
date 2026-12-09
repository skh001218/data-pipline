# 일반 [보기] 결과의 표와 PNG

`retail-general-query-transport.patch`는 일반 조회 결과에 PNG가 있을 때만 전송 방식을 바꾼다. 업로드 URL로 바이트를 전송한 뒤 게시 권한을 다시 확인하고, 원래 스레드에 네이티브 표와 PNG를 한 번에 게시한다. 파일 공유 정보와 답글에서 게시 위치, 봇, 첨부 파일 ID와 표의 셀을 대조한 뒤 영수증을 반환한다. 공유 정보가 아직 없으면 같은 파일을 한 번 더 조회한다. 게시 완료 응답이 유실되거나 검증이 실패하면 확인 불가로 처리한다.

PNG가 없는 일반 조회와 기존 버튼 카드는 원래 게시 경로를 사용한다. 전문 Retail 조회는 기존 `post_retail_result` 경로를 사용한다. 이 패치의 대상은 `elp-standing-release/slack_publisher.py` 한 파일이다.

## 검토용 사본에 적용

현재 main의 예제 경로는 [기존 표 패치](README.md)를 적용하고 `expected.sha256` 검증을 마친 사본에서 시작한다. Dec09 sealed-date-only 소스를 검토하는 경우에는 별도 사본에서 아래 Dec09 기준 해시를 사용한다. `OVERLAY`는 이 디렉터리의 절대 경로다.

| 기준 | 적용 전 publisher SHA-256 | 적용 후 publisher SHA-256 |
| --- | --- | --- |
| 기존 표 패치 적용 결과 | `edd8b46fa07ae3e5df6eec78aeab4186f90a8224cbb2edb6f1463606a733619f` | `2e2c484aa03f5a8abce735739b697690c4b9d7fca6d4dd1b96d58ef0c15df705` |
| Dec09 sealed-date-only 사본 | `035b2c71d992eb5d28416461caa8ae5af67b74b84ed3447d35c53b906387dec6` | `acb638cd15e07805237758aa980655b47762b84e4f9d24b8dc20da9478e6a89f` |

검토용 사본의 릴리스 루트에서 해당 행의 해시를 `BEFORE`와 `AFTER`에 지정한다.

```sh
printf '%s  %s\n' "$BEFORE" elp-standing-release/slack_publisher.py | sha256sum -c &&
git apply --check "$OVERLAY/retail-general-query-transport.patch" &&
git apply "$OVERLAY/retail-general-query-transport.patch" &&
printf '%s  %s\n' "$AFTER" elp-standing-release/slack_publisher.py | sha256sum -c &&
git apply --reverse --check "$OVERLAY/retail-general-query-transport.patch"
```

## 검증 근거

기준 main은 `cc5ae5d1b28e89727d5e851d354eff1454feceb3`이다. 인수 매니페스트의 SHA-256은 `dc146157c2dfced2008231d7e9cad0a2c8041e193f38b09b50e9572aba061b65`이고, 원본 패치의 SHA-256은 `ab2656976e13ad97dad87e902b765eb011314da361294a86e6746b79e1065a79`이다. 두 기준에서 적용 후 역적용으로 기준 파일의 바이트를 복원했다.

검증한 인수 라이브러리로 두 publisher 사본에서 국가별 조회 통합 5건씩을 실행했다. 테스트는 실제 PNG를 디코딩하고 네이티브 표와 렌더러에 전달된 6개 값의 일치 및 중복 클릭 차단을 확인한다. SDK 대역을 사용한 일반 전송 5건씩에서 같은 스레드의 표와 첨부 파일, 불확실한 게시의 재전송 차단, 업로드 중 권한 만료, 표 전용 조회와 표 거부를 확인했다. 일반 전송 테스트 복사본은 대기 함수의 모킹 대상만 `time.sleep`으로 맞췄다. Dec09에서는 전문 Retail 전송 3건을 추가로 실행하고 해당 publisher 메서드 두 개의 소스가 바이트 단위로 같은지 확인했다. `_APP_SCOPE`가 포함된 Retail 소스는 Dec09 매니페스트 해시와 일치했다. Slack 응답과 PostgreSQL 읽기는 오프라인 대역으로 검증했다.

현재 main의 Stage2 차트 게이트웨이, 등록 차트 조회, 실시간 조회 회귀 검증은 총 54건 통과했다.
