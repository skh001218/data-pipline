# 일반 Slack 조회: Retail 국가별 일 매출

등록된 Retail 게시본에서 `online_retail_ii / country_daily_sales`를 조회한다. 이 도구가 지원하는 값은 `sales_excluding_cancellations`(`net_amount − cancel_amount`, GBP)이며, `country = United Kingdom`과 시작·종료일을 모두 지정한다. 날짜는 Europe/London, 양 끝을 포함해 최대 31일이다. 게시본에 없는 날짜를 0으로 채우지 않는다.

일반 조회 도구에서 `metrics list`로 지표를 찾고 같은 스레드의 [보기]를 눌러야 결과를 읽는다. 출처의 현재 게시 포인터와 등록 영수증 일치 여부를 확인한 뒤 게시된 뷰에서 날짜 범위와 국가를 매개변수로 읽는다. 숫자 행과 PNG는 Slack 전송에만 쓰이며 모델에는 전달하지 않는다.

## 적용 범위

`slack-overlay/gateway/elp_i109_inputs.py`와 `slack-overlay/gateway/elp_country_daily/registered_query.py`는 기존 일반 도구에 추가한다. 기존 Retail 전용 도구, 앱 범위, 지문, 설치 권한은 변경하지 않는다. 일반 [보기] PNG 전송의 확인 절차는 [일반 조회 차트 전송 패치](slack-presentation/retail-general-query-transport.md)를 참고한다. 오버레이는 릴리스 사본에서 먼저 검증하며, 운영 적용과 재시작은 별도 승인이 필요하다.

## 수락 기준

2010-12-01~07의 값은 차례로 109,636.16 / 95,141.06 / 82,617.38 / (행 없음) / 51,706.40 / 106,644.24 / 193,721.26 GBP이다. 승인 전 행 읽기가 없고, 이전 또는 등록되지 않은 버전은 결과를 보내지 않아야 한다. PNG와 표가 같은 스레드에 한 번만 표시돼야 한다. 전송 결과가 불확실하면 자동으로 다시 게시하지 않는다.

Dec09 봉인 런타임을 읽기 전용으로 참조하는 오프라인 시험은 현재 checkout의 두 오버레이 파일을 가져온다. 실제 Slack이나 DB에는 접속하지 않는다.

```sh
RETAIL_COUNTRY_SEALED_RUNTIME=/path/to/sealed-date-only/runtime \
  python -m pytest -q tests/test_retail_general_country_query.py
```
