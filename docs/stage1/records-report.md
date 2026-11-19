# 1단계 논리 CSV 레코드 번호와 이벤트 ID

기획서 v9 6.1의 논리 CSV 레코드 번호 부여와 승인된 이벤트 ID 연결을 구현했다.

## 리더 계약

- `ingest.records.iter_csv_records(stream, source_file_id)`는 ZIP 또는 gzip 리더가 반환한 검증 바이너리 스트림과 원본 압축 컨테이너의 파일 ID를 받아 `CSVRecord`를 한 건씩 반환한다. 파일 ID는 호출 즉시 기존 `ingest.identity.source_event_id`로 검증한다. 따라서 데이터 행이 없거나 순회를 시작하지 않아도 잘못된 파일 ID를 거부한다.
- 첫 논리 레코드에서 `event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session`의 열 이름과 순서를 검사한다. 헤더가 없거나 다르면 `ValueError`를 발생시킨다. 헤더만 있으면 데이터 레코드가 0건이다.
- 각 레코드에는 `source_file_id`, 1부터 시작하는 `source_record_no`, 승인 로직으로 계산한 `source_event_id`, CSV 파싱 직후의 필드 문자열 목록 `fields`가 있다. 따옴표 안의 줄바꿈, 공백, 빈 문자열과 숫자 모양 문자열을 보존한다. 열 개수가 다른 행도 모든 필드와 번호를 유지한다. 내용이 같은 행도 순서대로 반환하며 각각 별도 번호와 ID를 갖는다.
- UTF-8 엄격 디코딩과 표준 `csv.reader(strict=True)`를 사용한다. `UnicodeDecodeError`, `csv.Error`, 검증 스트림의 읽기 오류는 호출자에게 전파한다. CSV 순회에서 예외가 발생하면 그 지점에서 종료한다.
- 전체 입력의 CSV 검증을 위해 압축 리더 context 안에서 iterator를 끝까지 소비한다. 중간에 중단하면 해당 context 안에서 iterator를 닫는다. 종료 시 텍스트 래퍼와 버퍼를 각각 분리해 호출자가 소유한 바이트 스트림을 열어 둔다. 이때 CSV 검증은 소비한 레코드까지만 수행되며, 압축 리더는 context 종료에서 자체 검증을 계속한다.

## 실제 시험 출력과 TDD 근거

의존성 동기화, 네트워크, 환경 파일 로딩, pytest 캐시 및 바이트코드 생성을 끄고 기존 uv 가상환경을 사용했다.

1. 구현 파일 생성 전에 새 시험을 실행했다. 25개 사례 모두 `ingest.records` 부재로 실패했다.

   ```text
   $ uv run pytest tests/test_csv_records.py -q
   FFFFFFFFFFFFFFFFFFFFFFFFF                                                [100%]
   25 failed in 0.12s
   ```

2. 기본 순회와 ID 연결 후에 같은 시험을 실행했다. 따옴표 안 CRLF가 LF로 바뀌었고, 잘못된 헤더 6종과 해시 7종 및 손상된 따옴표 2종이 거부되지 않아 각각 실패했다.

   ```text
   $ uv run pytest tests/test_csv_records.py -q
   F..FFFFFFFFFFFFFFF.......                                                [100%]
   16 failed, 9 passed in 0.11s
   ```

3. 헤더·호출 시 해시 검증, CRLF 보존, 엄격 CSV 파싱을 구현한 뒤 실행했다.

   ```text
   $ uv run pytest tests/test_csv_records.py -q
   .........................                                                [100%]
   25 passed in 0.05s

   $ uv run pytest tests/test_csv_records.py tests/test_source_identity.py tests/test_archive_reader.py tests/test_gzip_reader.py -q
   ........................................................................ [ 84%]
   .............                                                            [100%]
   85 passed in 0.10s
   ```

## Veri 최종 확인

논리 CSV 번호 부여와 기존 이벤트 ID 연결 한 기능은 Veri 1차 검토에서 명시적 통과했다. 최종 저장 전 표적 시험 25개를 독립 재실행해 모두 통과했으며, 설명 주석·docstring의 한글 작성과 코드 일치를 확인했다. 과거 TDD와 작성자 전체 시험 기록은 이번에 독립 재현하지 않았다. 행 격리·Parquet·미게시 통합·실제 월 파일 및 1단계 전체 게이트는 미검증이다.

## 검증 범위 및 남은 사항

메모리 픽스처에서 멀티라인 CRLF, 중복, 헤더 변형, 너비가 다른 행, 닫히지 않은 따옴표, 잘못된 UTF-8, 파일 ID 형식, 지연 순회를 확인했다. ZIP과 gzip 모두 전체 소비 및 조기 종료 시 스트림 소유권을 확인했고, gzip CSV 순회를 일찍 닫아도 압축 리더가 종료 시 후행 바이트를 거부함을 확인했다. 리더 범위에서 추가 기획 결정이 필요한 차단 사유는 없었다. `bronze_split`의 행 격리, Parquet, 게시와 원본 레이크·실제 월 파일 처리는 이번 검증 범위 밖이다.
