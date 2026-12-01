# 거래형 이벤트 ID 선택

## 지원

- `identity: {event_id: file_record}`: 기존 `ingest.identity.source_event_id(fileSHA, record_no)`를 그대로 사용한다.
- `identity: {event_id: natural_key, natural_key: [Invoice, StockCode]}`: 원본이 해당 열 조합의 고유성을 보장할 때만 선택한다. 위 열 이름은 형식 예시이며 실제 Online Retail II에서 고유함을 뜻하지 않는다.
- 자연키 처리는 기존 `ingest.identity` 모듈에 추가한 `natural_event_id` 함수를 XLSX 리더가 호출한다. 원래 `source_event_id` 함수 본문은 변경하지 않았다.

## 자연키 규약과 실패 안전

소스 식별자와 선언한 순서의 `[열 이름, 원문 값]` 쌍을 UTF-8 JSON 배열(`ensure_ascii=False`, 공백 없는 구분자)로 직렬화한다. `natural_key:v1:` 바이트 접두사와 함께 SHA-256을 계산한다. 파일 SHA나 물리 행번호를 자연키에 섞지 않으므로 파일 압축 바이트가 달라도 동일 소스·동일 키의 ID는 같다. 문자열 공백·유니코드·숫자 표기를 임의 정규화하지 않는다.

빈 키 목록·중복 키 열·잘못된 모드는 계약 단계에서 키 경로와 함께 거부한다. 선언 열이 헤더에 없거나 행의 키 값이 비면 `identity.natural_key` 오류로 전체 실행을 거부한다. 시트를 가로지르는 동일 키도, 원문 내용이 같든 다르든, 조용히 삭제·합산·덮어쓰지 않고 전체 실행을 거부한다. 따라서 원본 키가 고유하다는 선언이 사실이 아니면 새 결과를 게시하지 않는다.

키 중복은 profile scratch의 임시 SQLite 인덱스로 확인하며 메모리에 전행 키 집합을 누적하지 않는다. 정상 종료·예외·generator 종료의 `finally`에서 인덱스 연결과 임시 경로를 닫는다. 원문 키 값은 오류 메시지에 넣지 않는다. prepare는 입력 전체가 완료돼야 성공하며 그 후에만 기존 게시 경로를 호출할 수 있다.

## Online Retail II가 file_record인 이유

공식 제공 열은 Invoice, StockCode, Description, Quantity, InvoiceDate, Price, Customer ID, Country다. 이 목록에는 문서화된 고유 원본 행키가 없다. Invoice는 송장 식별자이므로 여러 상품행이 공유하며 `(Invoice, StockCode)` 조합의 고유성도 원자료 설명에서 보장하지 않는다. 원본에 없는 `line_no`를 새로 만들어 자연키라고 하지 않는다. 이 소스는 기존 file_record를 유지하면서 **자연키 선택 기능 자체는 별도로 지원**한다.

출처: https://archive.ics.uci.edu/dataset/502/online+retail+ii 및 정본 docs/history/plan-detail-v20.4/11-generalization.md §17.6·17.17.

## 후속 변경의 경계

원 G2 실행·완료 인계서·15파일·실제 원본·게시본은 동결 상태다. 이 문서와 소스 계약 주석은 별도 후속 후보에만 추가한다. 계약 YAML 주석도 raw SHA를 바꾸므로 향후 계약 fingerprint는 달라지지만, 원실행의 계약 SHA나 결과를 갱신하지 않는다. 실제 전체 데이터 재실행은 하지 않았다. 소형 합성 XLSX로 결정성·누락·중복·기존 file_record 및 prepare의 게시 전 실패를 확인했다.
